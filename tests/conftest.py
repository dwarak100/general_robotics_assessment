import socket
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from cloud_service.cloud_data_types import CloudServiceConfig
    from common.system_config import SystemConfig
    from robot.robot_data_types import RobotConfig
    from user.user_data_types import UserConfig


def find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def make_system_config(
    port: int | None = None,
    max_link_recovery_attempts: int = 3,
    link_recovery_delay_s: float = 1.0,
) -> "SystemConfig":
    from common.system_config import (
        CloudServiceEndpointConfig,
        RobotTopicsConfig,
        RosConfig,
        SystemConfig,
        WebRtcConfig,
    )

    resolved_port = port if port is not None else find_free_port()
    return SystemConfig(
        cloud_service=CloudServiceEndpointConfig(
            listen_host="127.0.0.1",
            host="127.0.0.1",
            port=resolved_port,
        ),
        webrtc=WebRtcConfig(
            ice_servers=(),
            metrics_report_interval_s=1.0,
            max_link_recovery_attempts=max_link_recovery_attempts,
            link_recovery_delay_s=link_recovery_delay_s,
        ),
        ros=RosConfig(qos_depth=10, service_timeout_s=20.0),
        ros_topics=RobotTopicsConfig(
            sensor_template="robot/{robot_id}/sensor",
            command_template="robot/{robot_id}/command",
            processed_template="robot/{robot_id}/processed",
            status_template="robot/{robot_id}/status",
        ),
    )


def make_cloud_config(
    max_players: int = 10,
    ready_timeout_s: float = 8.0,
    heartbeat_timeout_s: float = 15.0,
    heartbeat_check_interval_s: float = 2.0,
    ws_heartbeat_s: float = 10.0,
) -> "CloudServiceConfig":
    from cloud_service.cloud_data_types import (
        CloudRosTopicsConfig,
        CloudServiceConfig,
        HeartbeatConfig,
        PlayerConfig,
        SensorAnalyzerConfig,
    )

    return CloudServiceConfig(
        player=PlayerConfig(max_players=max_players, ready_timeout_s=ready_timeout_s),
        heartbeat=HeartbeatConfig(
            timeout_s=heartbeat_timeout_s,
            check_interval_s=heartbeat_check_interval_s,
            ws_heartbeat_s=ws_heartbeat_s,
        ),
        sensor_analyzer=SensorAnalyzerConfig(normal_state_min=0.0, normal_state_max=100.0),
        ros_topics=CloudRosTopicsConfig(player_status_template="player/{robot_id}/status"),
    )


def make_robot_config(robot_id: str = "test_robot_1") -> "RobotConfig":
    from robot.robot_data_types import RobotConfig, RobotRosTopicsConfig, RobotSimulatorConfig

    return RobotConfig(
        robot_id=robot_id,
        heartbeat_interval_s=5.0,
        sensor_period_s=1.0,
        simulator=RobotSimulatorConfig(
            initial_state=25.5,
            max_linear_speed_mps=0.5,
            max_angular_speed_rps=1.5708,
        ),
        ros_topics=RobotRosTopicsConfig(turtlesim_cmd_vel="/turtle1/cmd_vel"),
    )


def make_user_config(user_id: str = "test_user_1") -> "UserConfig":
    from user.user_data_types import UserConfig, UserRosParametersConfig, UserRosServicesConfig, UserRosTopicsConfig

    return UserConfig(
        user_id=user_id,
        list_robots_timeout_s=5.0,
        connect_timeout_s=15.0,
        ros_services=UserRosServicesConfig(
            list_robots="/user/list_robots",
            disconnect="/user/disconnect",
            connect_prefix="/user/connect",
        ),
        ros_topics=UserRosTopicsConfig(cmd_vel="/cmd_vel", status="/user/status"),
        ros_parameters=UserRosParametersConfig(target_robot="target_robot"),
    )
