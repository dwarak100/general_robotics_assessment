from common.system_config import FrozenConfig


class TriggerServiceResult(FrozenConfig):
    success: bool
    message: str
