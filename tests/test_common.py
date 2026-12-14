import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from cloud_service.cloud_data_types import CloudServiceConfig
from common.data_transport.webrtc.webrtc_channel_metrics import WebRtcChannelMetricsTracker
from common.data_transport.webrtc.webrtc_diagnostics import WebRtcDiagnostics
from common.data_transport.webrtc.webrtc_diagnostics_data_types import DtlsSetupRole, IceCandidateType
from common.ros_bridge.ros_message_codec import diagnostic_status_to_json, json_to_diagnostic_status
from common.system_config import SystemConfig, load_config
from robot.robot_data_types import RobotConfig
from tests.fixtures import INVALID_CONFIG_CASES, SAMPLE_SDP_OFFER, VALID_CONFIG_YAML
from tests.integration_test_config import IntegrationTestConfig
from user.user_data_types import UserConfig


def test_load_config_valid_yaml(tmp_path: Path) -> None:
    config_file = tmp_path / "system_config.yaml"
    config_file.write_text(VALID_CONFIG_YAML, encoding="utf-8")

    config = load_config(SystemConfig, config_file)

    assert config.cloud_service.listen_host == "0.0.0.0"
    assert config.cloud_service.port == 8000
    assert config.cloud_service.signaling_url == "ws://127.0.0.1:8000/ws"
    assert config.cloud_service.local_signaling_url == "ws://127.0.0.1:8000/ws"
    assert config.ros.qos_depth == 10
    assert config.ros_topics.sensor_topic("robot_1") == "robot/robot_1/sensor"


@pytest.mark.parametrize(("case_name", "yaml_text", "expected_field"), INVALID_CONFIG_CASES)
def test_load_config_invalid_yaml_fails_loudly(
    tmp_path: Path,
    case_name: str,
    yaml_text: str,
    expected_field: str,
) -> None:
    config_file = tmp_path / f"{case_name}.yaml"
    config_file.write_text(yaml_text, encoding="utf-8")

    with pytest.raises(SystemExit) as error_info:
        load_config(SystemConfig, config_file)

    assert expected_field in str(error_info.value)


def test_webrtc_diagnostics_parse_sdp_and_format() -> None:
    diagnostics = WebRtcDiagnostics()

    summary = diagnostics.parse_sdp(SAMPLE_SDP_OFFER, "offer")

    assert summary.sdp_type == "offer"
    assert summary.ice_ufrag == "AbCd"
    assert summary.dtls_setup == DtlsSetupRole.ACTPASS
    assert summary.max_message_size_bytes == 262144
    assert summary.candidate_summary.host_count == 1
    assert summary.candidate_summary.srflx_count == 1
    assert summary.candidate_summary.relay_count == 1
    assert summary.candidate_summary.candidates[1].candidate_type == IceCandidateType.SRFLX
    assert summary.candidate_summary.candidates[1].related_ip == "192.168.1.10"
    formatted = diagnostics.format_sdp_summary(summary, gather_duration_ms=12.5)
    assert "gather=12.5ms" in formatted
    assert "ufrag=AbCd" in formatted
    assert "1 host, 1 srflx, 1 relay" in formatted


def test_webrtc_diagnostics_sanitizes_ice_credentials() -> None:
    diagnostics = WebRtcDiagnostics()

    assert diagnostics.format_ice_servers(()) == "none"
    sanitized = diagnostics.format_ice_servers(("stun:stun.example.org:3478", "turn:user:secret@turn.example.org:3478"))
    assert "secret" not in sanitized
    assert "turn:turn.example.org:3478" in sanitized


def test_webrtc_channel_metrics_tracker_counts_tx_rx_and_rtt() -> None:
    class FakeSctp:
        _srtt = 0.0025

    class FakePeer:
        connectionState = "connected"
        sctp = FakeSctp()

    class FakeChannel:
        def __init__(self) -> None:
            self.label = "robot/test_robot_1/sensor"
            self.readyState = "open"
            self.bufferedAmount = 12
            self.sent: list[Any] = []
            self._handlers: dict[str, list[Callable[..., None]]] = {}

        def send(self, data: Any) -> None:
            self.sent.append(data)

        def on(self, event: str, handler: Callable[..., None]) -> None:
            self._handlers.setdefault(event, []).append(handler)

        def emit(self, event: str, *args: Any) -> None:
            for handler in self._handlers.get(event, []):
                handler(*args)

    tracker = WebRtcChannelMetricsTracker()
    peer: Any = FakePeer()
    channel: Any = FakeChannel()
    tracker.track_channel(peer, "robot:test_robot_1<-user:test_user_1", channel)

    channel.send('{"state": 25.5}')
    channel.emit("message", '{"command": "stop"}')
    snapshots = tracker.collect_snapshots()

    assert len(snapshots) == 1
    snapshot = snapshots[0]
    assert snapshot.channel_label == "robot/test_robot_1/sensor"
    assert snapshot.rtt_ms == pytest.approx(2.5)
    assert snapshot.tx_messages_total == 1
    assert snapshot.rx_messages_total == 1
    assert snapshot.tx_bytes_total == len('{"state": 25.5}')
    assert snapshot.rx_bytes_total == len('{"command": "stop"}')
    assert snapshot.buffered_amount_bytes == 12

    channel.emit("close")
    assert tracker.collect_snapshots() == []


def test_ros_message_codec_round_trips_telemetry_and_status() -> None:
    sensor_payload = json.dumps({"state": 25.5, "x": 1.25, "left_motor": 0.5, "last_command": "forward"})
    diagnostic = json_to_diagnostic_status("robot_robot_1", sensor_payload)

    assert diagnostic.name == "robot_robot_1"
    assert diagnostic.message == "telemetry"
    restored = json.loads(diagnostic_status_to_json(diagnostic))
    assert restored["state"] == pytest.approx(25.5)
    assert restored["x"] == pytest.approx(1.25)
    assert restored["last_command"] == "forward"

    status_payload = json.dumps(
        {
            "from": "robot:robot_1",
            "event": "command_executed",
            "command": "stop",
            "state": {"state": 25.5, "left_motor": 0.0},
        }
    )
    status_diagnostic = json_to_diagnostic_status("robot_robot_1", status_payload)
    assert status_diagnostic.name == "robot:robot_1"
    assert status_diagnostic.message == "command_executed (stop)"
    keys = {entry.key for entry in status_diagnostic.values}
    assert {"command", "state", "left_motor"}.issubset(keys)


def test_load_all_runtime_yaml_configs() -> None:
    config_dir = Path(__file__).resolve().parent.parent / "config"
    system_config = load_config(SystemConfig, config_dir / "system_config.yaml")
    cloud_config = load_config(CloudServiceConfig, config_dir / "cloud_service_config.yaml")
    robot_config = load_config(RobotConfig, config_dir / "robot_config.yaml")
    user_config = load_config(UserConfig, config_dir / "user_config.yaml")
    test_system_config = load_config(SystemConfig, config_dir / "test" / "system_config.yaml")
    test_config = load_config(IntegrationTestConfig, config_dir / "test" / "test_config.yaml")

    assert system_config.cloud_service.port == 8000
    assert cloud_config.player.max_players > 0
    assert cloud_config.player.ready_timeout_s < user_config.connect_timeout_s < system_config.ros.service_timeout_s
    assert robot_config.robot_id == "robot_1"
    assert user_config.user_id == "user_1"
    assert test_system_config.cloud_service.host == test_config.containers.cloud_service
