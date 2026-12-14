from pydantic import Field

from common.system_config import FrozenConfig


class UserRosServicesConfig(FrozenConfig):
    list_robots: str
    disconnect: str
    connect_prefix: str

    def connect_service(self, robot_id: str) -> str:
        return f"{self.connect_prefix}/{robot_id}"


class UserRosTopicsConfig(FrozenConfig):
    cmd_vel: str
    status: str


class UserRosParametersConfig(FrozenConfig):
    target_robot: str


class UserConfig(FrozenConfig):
    user_id: str
    list_robots_timeout_s: float = Field(gt=0.0)
    connect_timeout_s: float = Field(gt=0.0)
    ros_services: UserRosServicesConfig
    ros_topics: UserRosTopicsConfig
    ros_parameters: UserRosParametersConfig
