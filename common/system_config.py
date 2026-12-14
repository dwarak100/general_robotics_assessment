from pathlib import Path
from typing import TypeVar

import yaml
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from common.data_transport.signaling.signaling_data_types import SIGNALING_PATH

ConfigModel = TypeVar("ConfigModel", bound=BaseModel)


class FrozenConfig(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


def load_config(model_type: type[ConfigModel], path: Path) -> ConfigModel:
    try:
        raw_config = yaml.safe_load(path.read_text())
        return model_type.model_validate(raw_config)
    except ValidationError as error:
        problems = "\n".join(f"  {'.'.join(map(str, detail['loc']))}: {detail['msg']}" for detail in error.errors())
        raise SystemExit(f"Invalid {path}:\n{problems}")


class CloudServiceEndpointConfig(FrozenConfig):
    listen_host: str
    host: str
    port: int = Field(gt=0, lt=65536)

    @property
    def signaling_url(self) -> str:
        return f"ws://{self.host}:{self.port}{SIGNALING_PATH}"

    @property
    def local_signaling_url(self) -> str:
        local_host = "127.0.0.1" if self.listen_host == "0.0.0.0" else self.listen_host
        return f"ws://{local_host}:{self.port}{SIGNALING_PATH}"


class WebRtcConfig(FrozenConfig):
    ice_servers: tuple[str, ...]
    metrics_report_interval_s: float = Field(gt=0.0)
    max_link_recovery_attempts: int = Field(ge=0)
    link_recovery_delay_s: float = Field(ge=0.0)


class RosConfig(FrozenConfig):
    qos_depth: int = Field(gt=0)
    service_timeout_s: float = Field(gt=0.0)


class RobotTopicsConfig(FrozenConfig):
    sensor_template: str
    command_template: str
    processed_template: str
    status_template: str

    def sensor_topic(self, robot_id: str) -> str:
        return self.sensor_template.format(robot_id=robot_id)

    def command_topic(self, robot_id: str) -> str:
        return self.command_template.format(robot_id=robot_id)

    def processed_topic(self, robot_id: str) -> str:
        return self.processed_template.format(robot_id=robot_id)

    def status_topic(self, robot_id: str) -> str:
        return self.status_template.format(robot_id=robot_id)


class SystemConfig(FrozenConfig):
    cloud_service: CloudServiceEndpointConfig
    webrtc: WebRtcConfig
    ros: RosConfig
    ros_topics: RobotTopicsConfig
