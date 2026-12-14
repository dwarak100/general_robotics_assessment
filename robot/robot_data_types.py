from pydantic import Field

from common.system_config import FrozenConfig


class RobotSimulatorConfig(FrozenConfig):
    initial_state: float
    max_linear_speed_mps: float = Field(gt=0.0)
    max_angular_speed_rps: float = Field(gt=0.0)


class RobotRosTopicsConfig(FrozenConfig):
    turtlesim_cmd_vel: str


class RobotConfig(FrozenConfig):
    robot_id: str
    heartbeat_interval_s: float = Field(gt=0.0)
    sensor_period_s: float = Field(gt=0.0)
    simulator: RobotSimulatorConfig
    ros_topics: RobotRosTopicsConfig
