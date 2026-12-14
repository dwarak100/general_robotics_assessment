import asyncio
import json
from typing import Any

import pytest

from cloud_service.cloud_session_manager import CloudSessionManager
from cloud_service.player_session_manager import PlayerSessionManager
from cloud_service.sensor_analyzer import SensorAnalyzer
from common.data_transport.signaling import SignalingClient, SignalingMessageType
from tests.conftest import make_cloud_config, make_system_config


@pytest.mark.parametrize(
    ("state_value", "expected_status"),
    [
        (0.0, "normal"),
        (25.5, "normal"),
        (100.0, "normal"),
        (-0.1, "warning"),
        (100.1, "warning"),
    ],
)
def test_sensor_analyzer_boundaries(state_value: float, expected_status: str) -> None:
    test_analyzer = SensorAnalyzer()
    raw = json.dumps({"state": state_value, "x": 1.25})

    result = test_analyzer.analyze(raw)

    assert result["state"] == state_value
    assert result["status"] == expected_status
    assert result["x"] == 1.25


@pytest.mark.parametrize("bad_payload", ["not-json", "{}", '["list"]', '{"state": "abc"}'])
def test_sensor_analyzer_rejects_malformed_payload(bad_payload: str) -> None:
    test_analyzer = SensorAnalyzer()

    with pytest.raises(ValueError):
        test_analyzer.analyze(bad_payload)


@pytest.mark.asyncio
async def test_cloud_rejects_duplicate_robot_and_unknown_connect() -> None:
    system_config = make_system_config()
    cloud_config = make_cloud_config(max_players=1)
    test_cloud = CloudSessionManager(system_config, cloud_config)
    await test_cloud.start()
    client = SignalingClient()
    url = system_config.cloud_service.signaling_url

    try:
        async with client.connect(url) as test_robot:
            await test_robot.send({"type": SignalingMessageType.REGISTER_ROBOT, "robot_id": "test_robot_1"})
            registered = await test_robot.receive(SignalingMessageType.REGISTERED)
            assert registered["robot_id"] == "test_robot_1"

            async with client.connect(url) as duplicate_test_robot:
                await duplicate_test_robot.send(
                    {"type": SignalingMessageType.REGISTER_ROBOT, "robot_id": "test_robot_1"}
                )
                duplicate_error = await duplicate_test_robot.receive(SignalingMessageType.ERROR)
                assert "already registered" in str(duplicate_error["detail"])

            async with client.connect(url) as test_user:
                await test_user.send({"type": SignalingMessageType.REGISTER_USER, "user_id": "test_user_1"})
                await test_user.receive(SignalingMessageType.REGISTERED)

                await test_user.send({"type": SignalingMessageType.LIST_ROBOTS})
                robot_list = await test_user.receive(SignalingMessageType.ROBOT_LIST)
                assert len(robot_list["robots"]) == 1
                assert robot_list["robots"][0]["robot_id"] == "test_robot_1"

                await test_user.send({"type": SignalingMessageType.CONNECT_ROBOT, "robot_id": "missing_test_robot"})
                not_found = await test_user.receive(SignalingMessageType.ERROR)
                assert "not connected" in str(not_found["detail"])
    finally:
        await test_cloud.stop()


@pytest.mark.asyncio
async def test_cloud_heartbeat_timeout_evicts_silent_robot_and_allows_reregister() -> None:
    system_config = make_system_config()
    cloud_config = make_cloud_config(heartbeat_timeout_s=0.15, heartbeat_check_interval_s=0.05)
    test_cloud = CloudSessionManager(system_config, cloud_config)
    await test_cloud.start()
    client = SignalingClient()
    url = system_config.cloud_service.signaling_url

    try:
        async with client.connect(url) as silent_robot:
            await silent_robot.send({"type": SignalingMessageType.REGISTER_ROBOT, "robot_id": "test_robot_1"})
            await silent_robot.receive(SignalingMessageType.REGISTERED)

            await asyncio.sleep(0.35)

            async with client.connect(url) as rebooted_robot:
                await rebooted_robot.send({"type": SignalingMessageType.REGISTER_ROBOT, "robot_id": "test_robot_1"})
                registered = await rebooted_robot.receive(SignalingMessageType.REGISTERED)
                assert registered["robot_id"] == "test_robot_1"
    finally:
        await test_cloud.stop()


@pytest.mark.asyncio
async def test_cloud_pushes_robot_list_updates_to_connected_users() -> None:
    system_config = make_system_config()
    cloud_config = make_cloud_config()
    test_cloud = CloudSessionManager(system_config, cloud_config)
    await test_cloud.start()
    client = SignalingClient()
    url = system_config.cloud_service.signaling_url

    try:
        async with client.connect(url) as test_user:
            await test_user.send({"type": SignalingMessageType.REGISTER_USER, "user_id": "test_user_1"})
            await test_user.receive(SignalingMessageType.REGISTERED)

            async with client.connect(url) as test_robot:
                await test_robot.send({"type": SignalingMessageType.REGISTER_ROBOT, "robot_id": "test_robot_1"})
                await test_robot.receive(SignalingMessageType.REGISTERED)

                pushed_join = await test_user.receive(SignalingMessageType.ROBOT_LIST)
                assert [item["robot_id"] for item in pushed_join["robots"]] == ["test_robot_1"]

            pushed_leave = await test_user.receive(SignalingMessageType.ROBOT_LIST)
            assert pushed_leave["robots"] == []
    finally:
        await test_cloud.stop()


@pytest.mark.asyncio
async def test_cloud_rejects_missing_required_fields_with_error() -> None:
    system_config = make_system_config()
    cloud_config = make_cloud_config()
    test_cloud = CloudSessionManager(system_config, cloud_config)
    await test_cloud.start()
    client = SignalingClient()
    url = system_config.cloud_service.signaling_url

    try:
        async with client.connect(url) as bad_robot:
            await bad_robot.send({"type": SignalingMessageType.REGISTER_ROBOT})
            error = await bad_robot.receive(SignalingMessageType.ERROR)
            assert "robot_id" in str(error["detail"])

        async with client.connect(url) as bad_user:
            await bad_user.send({"type": SignalingMessageType.REGISTER_USER})
            error = await bad_user.receive(SignalingMessageType.ERROR)
            assert "user_id" in str(error["detail"])

        async with client.connect(url) as test_user:
            await test_user.send({"type": SignalingMessageType.REGISTER_USER, "user_id": "test_user_1"})
            await test_user.receive(SignalingMessageType.REGISTERED)
            await test_user.send({"type": SignalingMessageType.CONNECT_ROBOT})
            error = await test_user.receive(SignalingMessageType.ERROR)
            assert "robot_id" in str(error["detail"])
    finally:
        await test_cloud.stop()


@pytest.mark.asyncio
async def test_cloud_second_user_wait_timeout_keeps_socket_open_and_crashed_player_is_not_active() -> None:
    system_config = make_system_config()
    cloud_config = make_cloud_config(ready_timeout_s=0.1)
    test_cloud = CloudSessionManager(system_config, cloud_config)
    await test_cloud.start()
    client = SignalingClient()
    url = system_config.cloud_service.signaling_url

    async def stuck_player() -> None:
        await asyncio.sleep(10.0)

    async def crashed_player() -> None:
        return None

    stuck_task = asyncio.create_task(stuck_player())
    try:
        async with client.connect(url) as test_robot:
            await test_robot.send({"type": SignalingMessageType.REGISTER_ROBOT, "robot_id": "test_robot_1"})
            await test_robot.receive(SignalingMessageType.REGISTERED)

            test_cloud._player_tasks["test_robot_1"] = stuck_task
            test_cloud._player_ready_events["test_robot_1"] = asyncio.Event()

            async with client.connect(url) as second_user:
                await second_user.send({"type": SignalingMessageType.REGISTER_USER, "user_id": "test_user_2"})
                await second_user.receive(SignalingMessageType.REGISTERED)

                await second_user.send({"type": SignalingMessageType.CONNECT_ROBOT, "robot_id": "test_robot_1"})
                timeout_error = await second_user.receive(SignalingMessageType.ERROR)
                assert "failed to start" in str(timeout_error["detail"])

                finished_task = asyncio.create_task(crashed_player())
                await finished_task
                test_cloud._player_tasks["test_robot_1"] = finished_task

                await second_user.send({"type": SignalingMessageType.LIST_ROBOTS})
                robot_list = await second_user.receive(SignalingMessageType.ROBOT_LIST)
                assert robot_list["robots"][0]["has_player"] is False
    finally:
        stuck_task.cancel()
        await asyncio.gather(stuck_task, return_exceptions=True)
        await test_cloud.stop()


@pytest.mark.asyncio
async def test_cloud_does_not_leak_user_mapping_when_player_unavailable(monkeypatch: pytest.MonkeyPatch) -> None:
    system_config = make_system_config()
    cloud_config = make_cloud_config()
    test_cloud = CloudSessionManager(system_config, cloud_config)
    await test_cloud.start()
    client = SignalingClient()
    url = system_config.cloud_service.signaling_url

    async def noop_ensure(_robot_id: str) -> None:
        return None

    monkeypatch.setattr(test_cloud, "_ensure_player_running", noop_ensure)

    try:
        async with client.connect(url) as test_robot:
            await test_robot.send({"type": SignalingMessageType.REGISTER_ROBOT, "robot_id": "test_robot_1"})
            await test_robot.receive(SignalingMessageType.REGISTERED)

            async with client.connect(url) as test_user:
                await test_user.send({"type": SignalingMessageType.REGISTER_USER, "user_id": "test_user_1"})
                await test_user.receive(SignalingMessageType.REGISTERED)

                await test_user.send({"type": SignalingMessageType.CONNECT_ROBOT, "robot_id": "test_robot_1"})
                error = await test_user.receive(SignalingMessageType.ERROR)
                assert "unavailable" in str(error["detail"])
                assert test_cloud._robot_users["test_robot_1"] == set()
                assert test_cloud._user_robots["user:test_user_1"] == set()
    finally:
        await test_cloud.stop()


@pytest.mark.asyncio
async def test_signaling_ignores_malformed_json_frame_without_dropping_session() -> None:
    system_config = make_system_config()
    cloud_config = make_cloud_config()
    test_cloud = CloudSessionManager(system_config, cloud_config)
    await test_cloud.start()
    client = SignalingClient()
    url = system_config.cloud_service.signaling_url

    try:
        async with client.connect(url) as test_user:
            await test_user.send({"type": SignalingMessageType.REGISTER_USER, "user_id": "test_user_1"})
            await test_user.receive(SignalingMessageType.REGISTERED)

            await test_user._socket.send_str("{malformed json")
            await test_user.send({"type": SignalingMessageType.LIST_ROBOTS})
            robot_list = await test_user.receive(SignalingMessageType.ROBOT_LIST)
            assert robot_list["robots"] == []
    finally:
        await test_cloud.stop()


@pytest.mark.asyncio
async def test_player_recovers_failed_peer_by_reoffering(monkeypatch: pytest.MonkeyPatch) -> None:
    class FakePeer:
        def __init__(self) -> None:
            self.closed = False

        async def close(self) -> None:
            self.closed = True

    class FakeConnection:
        is_closed = False

    system_config = make_system_config(link_recovery_delay_s=0.0)
    cloud_config = make_cloud_config()
    player = PlayerSessionManager(system_config, cloud_config, "test_robot_1")
    fake_connection: Any = FakeConnection()
    player._connection = fake_connection
    failed_peer: Any = FakePeer()
    player._peers["robot:test_robot_1"] = failed_peer

    reoffered: list[str] = []

    async def fake_connect_to_robot(_connection: Any) -> None:
        reoffered.append("robot:test_robot_1")

    monkeypatch.setattr(player, "_connect_to_robot", fake_connect_to_robot)

    await player._recover_peer("robot:test_robot_1", failed_peer)

    assert failed_peer.closed is True
    assert reoffered == ["robot:test_robot_1"]
