import asyncio
import json
import math
from typing import Any

import pytest

from common.data_transport.signaling import SignalingMessageType
from robot.robot_session_manager import RobotSessionManager
from robot.simulator.sensor_simulator import SensorSimulator
from robot.simulator.simulated_jetbot import (
    DEFAULT_MAX_ANGULAR_SPEED_RPS,
    DEFAULT_MAX_LINEAR_SPEED_MPS,
    SimulatedJetBot,
)
from tests.conftest import make_robot_config, make_system_config


def test_simulated_jetbot_forward_and_kinematics() -> None:
    test_robot = SimulatedJetBot()
    test_robot.forward(0.6)
    test_robot.step(1.0)
    state = test_robot.read_sensor_state()

    expected_x = 0.6 * DEFAULT_MAX_LINEAR_SPEED_MPS * 1.0
    assert state["state"] == 25.5
    assert state["x"] == pytest.approx(expected_x, abs=1e-3)
    assert state["y"] == pytest.approx(0.0, abs=1e-3)
    assert state["yaw"] == pytest.approx(0.0, abs=1e-3)
    assert state["left_motor"] == 0.6
    assert state["right_motor"] == 0.6
    assert state["last_command"] == "forward"


def test_simulated_jetbot_turn_left_and_right() -> None:
    test_robot = SimulatedJetBot()
    test_robot.left(0.4)
    test_robot.step(0.5)
    state = test_robot.read_sensor_state()

    expected_angular_vel = 0.4 * DEFAULT_MAX_ANGULAR_SPEED_RPS
    assert state["x"] == pytest.approx(0.0, abs=1e-3)
    assert state["y"] == pytest.approx(0.0, abs=1e-3)
    assert state["yaw"] == pytest.approx(expected_angular_vel * 0.5, abs=1e-3)
    assert state["last_command"] == "left"

    test_robot.right(0.4)
    test_robot.step(0.5)
    assert test_robot.read_sensor_state()["yaw"] == pytest.approx(0.0, abs=1e-3)


def test_simulated_jetbot_clamps_motor_speeds_and_stops() -> None:
    test_robot = SimulatedJetBot()
    test_robot.set_motors(2.5, -3.0)
    state = test_robot.read_sensor_state()
    assert state["left_motor"] == 1.0
    assert state["right_motor"] == -1.0

    test_robot.backward(1.5)
    assert test_robot.read_sensor_state()["left_motor"] == -1.0
    assert test_robot.read_sensor_state()["right_motor"] == -1.0

    test_robot.stop()
    stopped = test_robot.read_sensor_state()
    assert stopped["left_motor"] == 0.0
    assert stopped["right_motor"] == 0.0
    assert stopped["last_command"] == "stop"


def test_simulated_jetbot_arc_motion() -> None:
    test_robot = SimulatedJetBot()
    test_robot.set_motors(0.2, 0.6)
    test_robot.step(0.5)
    state = test_robot.read_sensor_state()

    linear_vel = 0.5 * (0.2 + 0.6) * DEFAULT_MAX_LINEAR_SPEED_MPS
    yaw = 0.5 * (0.6 - 0.2) * DEFAULT_MAX_ANGULAR_SPEED_RPS * 0.5
    assert state["yaw"] == pytest.approx(yaw, abs=1e-3)
    assert state["x"] == pytest.approx(linear_vel * math.cos(yaw) * 0.5, abs=1e-3)
    assert state["y"] == pytest.approx(linear_vel * math.sin(yaw) * 0.5, abs=1e-3)


@pytest.mark.asyncio
async def test_sensor_simulator_publishes_valid_json() -> None:
    test_robot = SimulatedJetBot()
    test_robot.forward(0.5)
    test_simulator = SensorSimulator(test_robot)
    published: list[str] = []

    task = asyncio.create_task(test_simulator.publish_loop(published.append))
    try:
        await asyncio.sleep(0.05)
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    assert len(published) >= 1
    payload = json.loads(published[0])
    assert payload["state"] == 25.5
    assert payload["last_command"] == "forward"


def test_robot_execute_command_ignores_invalid_numeric_fields() -> None:
    robot_manager = RobotSessionManager(make_system_config(), make_robot_config())

    robot_manager._execute_command('{"command": "forward", "speed": "fast"}')
    robot_manager._execute_command('{"command": "set_motors", "left": "bad", "right": 0.5}')

    assert robot_manager._robot.left_motor == 0.0
    assert robot_manager._robot.right_motor == 0.0


@pytest.mark.asyncio
async def test_robot_failed_peer_closes_and_notifies_offerer() -> None:
    class FakePeer:
        def __init__(self) -> None:
            self.closed = False

        async def close(self) -> None:
            self.closed = True

    class FakeConnection:
        is_closed = False

        def __init__(self) -> None:
            self.sent: list[dict[str, Any]] = []

        async def send(self, message: dict[str, Any]) -> None:
            self.sent.append(message)

    robot_manager = RobotSessionManager(make_system_config(), make_robot_config("test_robot_1"))
    fake_connection: Any = FakeConnection()
    failed_peer: Any = FakePeer()
    robot_manager._connection = fake_connection
    robot_manager._peers["player:test_robot_1"] = failed_peer

    await robot_manager._handle_peer_failed("player:test_robot_1", failed_peer)

    assert failed_peer.closed is True
    assert "player:test_robot_1" not in robot_manager._peers
    assert fake_connection.sent == [
        {
            "type": SignalingMessageType.LINK_FAILED,
            "source_id": "robot:test_robot_1",
            "target_id": "player:test_robot_1",
            "robot_id": "test_robot_1",
        }
    ]
