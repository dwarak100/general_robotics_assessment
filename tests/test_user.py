import asyncio
import json
from typing import Any

import pytest

from common.data_transport.signaling import SignalingMessageType
from common.ros_bridge import TriggerServiceResult
from common.system_data_types import RobotCommandType
from tests.conftest import make_system_config, make_user_config
from user.user_session_manager import UserSessionManager


def test_user_twist_to_command_mapping(monkeypatch: pytest.MonkeyPatch) -> None:
    system_config = make_system_config()
    user_config = make_user_config(user_id="test_user_1")
    test_user = UserSessionManager(system_config, user_config)
    sent_commands: list[tuple[str, str]] = []

    def capture(robot_id: str, encoded: str) -> None:
        sent_commands.append((robot_id, encoded))

    test_user._active_robot_id = "test_robot_1"
    monkeypatch.setattr(test_user, "_forward_command_to_webrtc", capture)

    test_user._handle_twist_command(0.0, 0.0)
    test_user._handle_twist_command(0.5, 0.2)
    test_user._handle_twist_command(1.5, 0.8)

    assert len(sent_commands) == 3
    first_robot, first_raw = sent_commands[0]
    assert first_robot == "test_robot_1"
    assert json.loads(first_raw) == {"command": RobotCommandType.STOP}

    _, second_raw = sent_commands[1]
    second_payload = json.loads(second_raw)
    assert second_payload["command"] == RobotCommandType.SET_MOTORS
    assert second_payload["left"] == pytest.approx(0.3)
    assert second_payload["right"] == pytest.approx(0.7)

    _, third_raw = sent_commands[2]
    third_payload = json.loads(third_raw)
    assert third_payload["left"] == pytest.approx(0.7)
    assert third_payload["right"] == pytest.approx(1.0)


def test_user_twist_ignored_when_disconnected(monkeypatch: pytest.MonkeyPatch) -> None:
    system_config = make_system_config()
    user_config = make_user_config(user_id="test_user_1")
    test_user = UserSessionManager(system_config, user_config)
    called = False

    def capture(robot_id: str, encoded: str) -> None:
        nonlocal called
        called = True

    monkeypatch.setattr(test_user, "_forward_command_to_webrtc", capture)
    test_user._handle_twist_command(0.5, 0.0)
    assert not called


def test_user_disconnect_tears_down_all_robot_topics(monkeypatch: pytest.MonkeyPatch) -> None:
    class RecordingRosBridge:
        def __init__(self) -> None:
            self.unsubscribed: list[str] = []
            self.unpublished: list[str] = []
            self.published: list[tuple[str, str]] = []

        def unsubscribe(self, topic: str) -> None:
            self.unsubscribed.append(topic)

        def unpublish(self, topic: str) -> None:
            self.unpublished.append(topic)

        def publish_diagnostic(self, topic: str, payload: str) -> None:
            self.published.append((topic, payload))

    system_config = make_system_config()
    user_config = make_user_config(user_id="test_user_1")
    test_user = UserSessionManager(system_config, user_config)
    bridge = RecordingRosBridge()
    monkeypatch.setattr(test_user, "_ros_bridge", bridge)
    test_user._active_robot_id = "test_robot_1"
    test_user._control_topics_robot_id = "test_robot_1"

    test_user._active_robot_id = None
    test_user._teardown_robot_topics("test_robot_1")
    test_user._handle_incoming_topic("robot:test_robot_1", "robot/test_robot_1/sensor", '{"state": 25.5}')

    assert set(bridge.unsubscribed) == {"robot/test_robot_1/command", "/cmd_vel", "/user/status"}
    assert set(bridge.unpublished) == {
        "robot/test_robot_1/sensor",
        "robot/test_robot_1/processed",
        "robot/test_robot_1/status",
    }
    assert bridge.published == []


@pytest.mark.asyncio
async def test_user_connect_waits_for_both_robot_and_player_channels() -> None:
    class FakeChannel:
        def __init__(self, label: str, ready_state: str = "open") -> None:
            self.label = label
            self.readyState = ready_state
            self._handlers: dict[str, Any] = {}

        def on(self, event: str, handler: Any) -> None:
            self._handlers[event] = handler

    system_config = make_system_config()
    user_config = make_user_config(user_id="test_user_1")
    test_user = UserSessionManager(system_config, user_config)
    loop = asyncio.get_running_loop()
    connect_future: asyncio.Future[TriggerServiceResult] = loop.create_future()
    test_user._pending_connect = connect_future
    test_user._active_robot_id = "test_robot_1"

    command_channel: Any = FakeChannel("robot/test_robot_1/command")
    processed_channel: Any = FakeChannel("robot/test_robot_1/processed")
    status_channel: Any = FakeChannel("robot/test_robot_1/status")

    test_user._on_command_channel_open("test_robot_1", command_channel)
    assert not connect_future.done()

    test_user._attach_incoming_channel(
        processed_channel,
        "user:test_user_1<-player:test_robot_1",
        "player:test_robot_1",
        "test_robot_1",
        "robot/test_robot_1/processed",
        "robot/test_robot_1/status",
    )
    assert not connect_future.done()

    test_user._attach_incoming_channel(
        status_channel,
        "user:test_user_1<-player:test_robot_1",
        "player:test_robot_1",
        "test_robot_1",
        "robot/test_robot_1/processed",
        "robot/test_robot_1/status",
    )
    assert connect_future.done()
    assert connect_future.result().success is True


@pytest.mark.asyncio
async def test_user_target_robot_param_connects_or_disconnects(monkeypatch: pytest.MonkeyPatch) -> None:
    system_config = make_system_config()
    user_config = make_user_config(user_id="test_user_1")
    test_user = UserSessionManager(system_config, user_config)
    calls: list[str] = []

    async def fake_connect(robot_id: str) -> TriggerServiceResult:
        calls.append(f"connect:{robot_id}")
        return TriggerServiceResult(success=False, message=f"Robot '{robot_id}' is not connected")

    async def fake_disconnect() -> TriggerServiceResult:
        calls.append("disconnect")
        return TriggerServiceResult(success=True, message="Disconnected")

    monkeypatch.setattr(test_user, "_handle_connect_service", fake_connect)
    monkeypatch.setattr(test_user, "_handle_disconnect_service", fake_disconnect)

    missing_result = await test_user._handle_target_robot_param("missing_robot")
    disconnect_result = await test_user._handle_target_robot_param("")

    assert missing_result.success is False
    assert "missing_robot" in missing_result.message
    assert disconnect_result.success is True
    assert calls == ["connect:missing_robot", "disconnect"]


def test_user_exits_nonzero_when_cloud_connection_drops(monkeypatch: pytest.MonkeyPatch) -> None:
    test_user = UserSessionManager(make_system_config(), make_user_config())

    def fake_run(coro: Any) -> bool:
        coro.close()
        return False

    monkeypatch.setattr("user.user_session_manager.run_with_graceful_shutdown", fake_run)

    with pytest.raises(SystemExit):
        test_user.run()


@pytest.mark.asyncio
async def test_user_recovers_failed_robot_and_notifies_player_failure(monkeypatch: pytest.MonkeyPatch) -> None:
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

    test_user = UserSessionManager(make_system_config(link_recovery_delay_s=0.0), make_user_config("test_user_1"))
    fake_connection: Any = FakeConnection()
    test_user._connection = fake_connection
    test_user._active_robot_id = "test_robot_1"

    failed_player_peer: Any = FakePeer()
    test_user._peers["player:test_robot_1"] = failed_player_peer
    await test_user._recover_peer("player:test_robot_1", failed_player_peer)

    assert failed_player_peer.closed is True
    assert fake_connection.sent == [
        {
            "type": SignalingMessageType.LINK_FAILED,
            "source_id": "user:test_user_1",
            "target_id": "player:test_robot_1",
            "robot_id": "test_robot_1",
        }
    ]

    reoffered: list[tuple[str, str]] = []

    async def fake_connect_to_robot(_connection: Any, robot_id: str, robot_peer_id: str) -> None:
        reoffered.append((robot_id, robot_peer_id))

    monkeypatch.setattr(test_user, "_connect_to_robot", fake_connect_to_robot)

    failed_robot_peer: Any = FakePeer()
    test_user._peers["robot:test_robot_1"] = failed_robot_peer
    await test_user._recover_peer("robot:test_robot_1", failed_robot_peer)

    assert failed_robot_peer.closed is True
    assert test_user._active_robot_id == "test_robot_1"
    assert reoffered == [("test_robot_1", "robot:test_robot_1")]
