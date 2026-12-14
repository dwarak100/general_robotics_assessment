from enum import StrEnum

from common.system_config import FrozenConfig


class EntityType(StrEnum):
    CLOUD_SERVICE = "cloud_service"
    ROBOT = "robot"
    USER = "user"


class RobotStatus(StrEnum):
    ONLINE = "online"
    OFFLINE = "offline"


class RobotCommandType(StrEnum):
    FORWARD = "forward"
    BACKWARD = "backward"
    LEFT = "left"
    RIGHT = "right"
    STOP = "stop"
    SET_MOTORS = "set_motors"


class RobotSummary(FrozenConfig):
    robot_id: str
    status: RobotStatus
    has_player: bool
