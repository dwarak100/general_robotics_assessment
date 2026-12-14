from enum import StrEnum

SIGNALING_PATH = "/ws"


class SignalingMessageType(StrEnum):
    REGISTER_ROBOT = "register_robot"
    REGISTER_USER = "register_user"
    REGISTER_PLAYER = "register_player"
    REGISTER_MONITOR = "register_monitor"
    REGISTERED = "registered"
    HEARTBEAT = "heartbeat"
    LIST_ROBOTS = "list_robots"
    ROBOT_LIST = "robot_list"
    CONNECT_ROBOT = "connect_robot"
    DISCONNECT_ROBOT = "disconnect_robot"
    SESSION_READY = "session_ready"
    USER_JOINED = "user_joined"
    OFFER = "offer"
    ANSWER = "answer"
    LINK_FAILED = "link_failed"
    PEER_DISCONNECTED = "peer_disconnected"
    METRICS_CONTROL = "metrics_control"
    METRICS_REPORT = "metrics_report"
    METRICS_SNAPSHOT = "metrics_snapshot"
    ERROR = "error"
