import concurrent.futures
import json
import re
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from tests.integration_test_config import load_integration_test_config

REPO_ROOT = Path(__file__).resolve().parent.parent
CONFIG_DIR_HOST_PATH = REPO_ROOT / "config"
TEST_CONFIG_DIR_HOST_PATH = CONFIG_DIR_HOST_PATH / "test"
TEST_SYSTEM_CONFIG_PATH = TEST_CONFIG_DIR_HOST_PATH / "system_config.yaml"
TEST_CONFIG = load_integration_test_config(TEST_CONFIG_DIR_HOST_PATH / "test_config.yaml")
ROS_SETUP = "source /opt/ros/jazzy/setup.bash"
TRIGGER_RESPONSE_PATTERN = re.compile(r"success=(True|False),\s*message='(.*)'")


def _ros_exec(container: Any, ros_command: str) -> str:
    exec_result = container.exec_run(["bash", "-c", f"{ROS_SETUP} && {ros_command}"], demux=True)
    stdout_bytes, stderr_bytes = exec_result.output
    stdout_text = stdout_bytes.decode("utf-8", errors="replace").strip() if stdout_bytes else ""
    stderr_text = stderr_bytes.decode("utf-8", errors="replace").strip() if stderr_bytes else ""
    assert exec_result.exit_code == 0, f"Command failed ({exec_result.exit_code}): {ros_command}\n{stderr_text}"
    return stdout_text


def _call_trigger_service(container: Any, service_name: str) -> tuple[bool, str]:
    output = _ros_exec(container, f"ros2 service call {service_name} std_srvs/srv/Trigger {{}}")
    match = TRIGGER_RESPONSE_PATTERN.search(output)
    assert match is not None, f"Unexpected Trigger response output:\n{output}"
    return match.group(1) == "True", match.group(2)


def _connect_docker_client() -> Any:
    try:
        import docker
    except ModuleNotFoundError:
        pytest.skip("docker Python SDK not installed in this environment")
    try:
        docker_client = docker.from_env()
        docker_client.ping()
    except Exception:
        pytest.skip("Docker daemon not reachable from this environment")
    return docker_client


def _remove_container_if_exists(docker_client: Any, container_name: str) -> None:
    try:
        existing = docker_client.containers.get(container_name)
        existing.remove(force=True)
    except Exception:
        pass


def _recreate_network(docker_client: Any, network_name: str) -> Any:
    try:
        existing = docker_client.networks.get(network_name)
        existing.remove()
    except Exception:
        pass
    return docker_client.networks.create(name=network_name, driver="bridge")


def _start_service_container(
    docker_client: Any,
    service_name: str,
    container_name: str,
    network_name: str,
    restart_on_failure: bool,
) -> Any:
    image_tag = f"{TEST_CONFIG.image_prefix}-{service_name}"
    docker_client.images.build(path=str(REPO_ROOT), target=service_name, tag=image_tag, rm=True)
    _remove_container_if_exists(docker_client, container_name)
    restart_policy = {"Name": "on-failure"} if restart_on_failure else {"Name": "no"}
    entity_config_path = CONFIG_DIR_HOST_PATH / f"{service_name}_config.yaml"
    volumes = {
        str(TEST_SYSTEM_CONFIG_PATH): {"bind": "/app/config/system_config.yaml", "mode": "ro"},
        str(entity_config_path): {"bind": f"/app/config/{service_name}_config.yaml", "mode": "ro"},
    }
    return docker_client.containers.run(
        image=image_tag,
        name=container_name,
        detach=True,
        network=network_name,
        init=True,
        restart_policy=restart_policy,
        volumes=volumes,
    )


def _cleanup_stack(containers: dict[str, Any], network: Any) -> None:
    for container in reversed(list(containers.values())):
        try:
            container.stop(timeout=5)
        except Exception:
            pass
        try:
            container.remove(force=True)
        except Exception:
            pass
    if network is not None:
        try:
            network.remove()
        except Exception:
            pass


@pytest.fixture(scope="module")
def running_docker_stack() -> Iterator[dict[str, Any]]:
    docker_client = _connect_docker_client()
    containers: dict[str, Any] = {}
    network: Any = None
    try:
        for container_name in (
            TEST_CONFIG.containers.cloud_service,
            TEST_CONFIG.containers.robot,
            TEST_CONFIG.containers.user,
        ):
            _remove_container_if_exists(docker_client, container_name)
        network = _recreate_network(docker_client, TEST_CONFIG.docker_network)
        containers["cloud_service"] = _start_service_container(
            docker_client, "cloud_service", TEST_CONFIG.containers.cloud_service, TEST_CONFIG.docker_network, False
        )
        containers["robot"] = _start_service_container(
            docker_client, "robot", TEST_CONFIG.containers.robot, TEST_CONFIG.docker_network, True
        )
        containers["user"] = _start_service_container(
            docker_client, "user", TEST_CONFIG.containers.user, TEST_CONFIG.docker_network, True
        )
        time.sleep(TEST_CONFIG.startup_wait_s)
        yield containers
    finally:
        _cleanup_stack(containers, network)
        docker_client.close()


def test_01_container_local_ros_isolation(running_docker_stack: dict[str, Any]) -> None:
    robot_nodes = _ros_exec(running_docker_stack["robot"], "ros2 node list").splitlines()
    cloud_nodes = [
        line for line in _ros_exec(running_docker_stack["cloud_service"], "ros2 node list").splitlines() if line.strip()
    ]
    user_nodes = _ros_exec(running_docker_stack["user"], "ros2 node list").splitlines()

    assert "/robot_robot_1" in robot_nodes
    assert "/user_user_1" not in robot_nodes
    assert cloud_nodes == []
    assert "/user_user_1" in user_nodes
    assert "/robot_robot_1" not in user_nodes


def test_02_robot_discovery_and_pre_connect_topics(running_docker_stack: dict[str, Any]) -> None:
    success, message = _call_trigger_service(running_docker_stack["user"], "/user/list_robots")
    assert success
    robots = json.loads(message)
    assert len(robots) == 1
    assert robots[0]["robot_id"] == "robot_1"
    assert robots[0]["status"] == "online"
    assert robots[0]["has_player"] is False

    user_topics = set(_ros_exec(running_docker_stack["user"], "ros2 topic list").splitlines())
    assert "/cmd_vel" not in user_topics
    assert "/robot/robot_1/command" not in user_topics
    assert "/robot/robot_1/sensor" not in user_topics
    assert "/robot/robot_1/processed" not in user_topics
    assert "/robot/robot_1/status" not in user_topics
    assert "/user/status" not in user_topics


def test_03_connect_spawns_player_and_activates_control_topics(running_docker_stack: dict[str, Any]) -> None:
    success, message = _call_trigger_service(running_docker_stack["user"], "/user/connect/robot_1")
    assert success, message
    time.sleep(TEST_CONFIG.settle_wait_s)

    cloud_nodes = _ros_exec(running_docker_stack["cloud_service"], "ros2 node list").splitlines()
    assert "/player_robot_1" in cloud_nodes

    user_topics = set(_ros_exec(running_docker_stack["user"], "ros2 topic list").splitlines())
    assert "/cmd_vel" in user_topics
    assert "/robot/robot_1/command" in user_topics
    assert "/user/status" in user_topics


def test_04_sensor_and_processed_telemetry_fanout(running_docker_stack: dict[str, Any]) -> None:
    echo_timeout_s = TEST_CONFIG.echo_timeout_s
    robot_sensor = _ros_exec(
        running_docker_stack["robot"],
        f"timeout {echo_timeout_s} ros2 topic echo --full-length --once /robot/robot_1/sensor",
    )
    cloud_processed = _ros_exec(
        running_docker_stack["cloud_service"],
        f"timeout {echo_timeout_s} ros2 topic echo --full-length --once /robot/robot_1/processed",
    )
    user_processed = _ros_exec(
        running_docker_stack["user"],
        f"timeout {echo_timeout_s} ros2 topic echo --full-length --once /robot/robot_1/processed",
    )

    assert "value: '25.5'" in robot_sensor
    assert "value: '25.5'" in cloud_processed
    assert "value: normal" in cloud_processed
    assert "value: '25.5'" in user_processed
    assert "value: normal" in user_processed


def test_05_commands_and_cmd_vel_drive_robot_and_turtlesim(running_docker_stack: dict[str, Any]) -> None:
    command_pub = (
        "ros2 topic pub --once /robot/robot_1/command std_msgs/msg/String "
        '"{data: \'{\\"command\\": \\"forward\\", \\"speed\\": 0.5}\'}"'
    )
    _ros_exec(running_docker_stack["user"], command_pub)

    turtlesim_echo = (
        f"timeout {TEST_CONFIG.echo_timeout_s} ros2 topic echo --full-length --once "
        "/turtle1/cmd_vel geometry_msgs/msg/Twist"
    )
    with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
        watcher = pool.submit(_ros_exec, running_docker_stack["robot"], turtlesim_echo)
        time.sleep(TEST_CONFIG.watcher_ready_wait_s)
        _ros_exec(
            running_docker_stack["user"],
            'ros2 topic pub --once /cmd_vel geometry_msgs/msg/Twist "{linear: {x: 0.4}, angular: {z: 0.2}}"',
        )
        turtlesim_stdout = watcher.result(timeout=TEST_CONFIG.cli_timeout_s)

    assert "x: 0.2" in turtlesim_stdout


def test_06_player_status_reaches_robot_and_user(running_docker_stack: dict[str, Any]) -> None:
    echo_timeout_s = TEST_CONFIG.echo_timeout_s
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        robot_watcher = pool.submit(
            _ros_exec,
            running_docker_stack["robot"],
            f"timeout {echo_timeout_s} ros2 topic echo --full-length --once /robot/robot_1/status",
        )
        user_watcher = pool.submit(
            _ros_exec,
            running_docker_stack["user"],
            f"timeout {echo_timeout_s} ros2 topic echo --full-length --once /robot/robot_1/status",
        )
        time.sleep(TEST_CONFIG.watcher_ready_wait_s)
        _ros_exec(
            running_docker_stack["cloud_service"],
            "ros2 topic pub --once /player/robot_1/status std_msgs/msg/String \"{data: 'player_ping'}\"",
        )
        robot_status = robot_watcher.result(timeout=TEST_CONFIG.cli_timeout_s)
        user_status = user_watcher.result(timeout=TEST_CONFIG.cli_timeout_s)

    assert "player_ping" in robot_status
    assert "player_ping" in user_status


def test_07_disconnect_and_reconnect_leaves_zero_leaked_nodes(running_docker_stack: dict[str, Any]) -> None:
    success, _ = _call_trigger_service(running_docker_stack["user"], "/user/disconnect")
    assert success
    time.sleep(TEST_CONFIG.settle_wait_s)

    user_topics = set(_ros_exec(running_docker_stack["user"], "ros2 topic list").splitlines())
    assert "/cmd_vel" not in user_topics
    assert "/robot/robot_1/command" not in user_topics
    assert "/robot/robot_1/sensor" not in user_topics
    assert "/robot/robot_1/processed" not in user_topics
    assert "/robot/robot_1/status" not in user_topics
    assert "/user/status" not in user_topics

    cloud_nodes = [
        line for line in _ros_exec(running_docker_stack["cloud_service"], "ros2 node list").splitlines() if line.strip()
    ]
    assert cloud_nodes == []

    reconnect_success, reconnect_message = _call_trigger_service(
        running_docker_stack["user"],
        "/user/connect/robot_1",
    )
    assert reconnect_success, reconnect_message
    disconnect_again, _ = _call_trigger_service(running_docker_stack["user"], "/user/disconnect")
    assert disconnect_again
