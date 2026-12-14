from dataclasses import dataclass

from pydantic import Field

from common.system_config import FrozenConfig
from common.system_data_types import RobotStatus


class PlayerConfig(FrozenConfig):
    max_players: int = Field(gt=0)
    ready_timeout_s: float = Field(gt=0.0)


class HeartbeatConfig(FrozenConfig):
    timeout_s: float = Field(gt=0.0)
    check_interval_s: float = Field(gt=0.0)
    ws_heartbeat_s: float = Field(gt=0.0)


class SensorAnalyzerConfig(FrozenConfig):
    normal_state_min: float
    normal_state_max: float


class CloudRosTopicsConfig(FrozenConfig):
    player_status_template: str

    def player_status_topic(self, robot_id: str) -> str:
        return self.player_status_template.format(robot_id=robot_id)


class CloudServiceConfig(FrozenConfig):
    player: PlayerConfig
    heartbeat: HeartbeatConfig
    sensor_analyzer: SensorAnalyzerConfig
    ros_topics: CloudRosTopicsConfig


@dataclass
class RobotRegistryEntry:
    robot_id: str
    peer_id: str
    status: RobotStatus
    last_heartbeat_at: float
