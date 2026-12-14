from pathlib import Path

import yaml
from pydantic import BaseModel, ConfigDict, Field, ValidationError


class FrozenTestConfig(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class TestContainersConfig(FrozenTestConfig):
    cloud_service: str
    robot: str
    user: str


class IntegrationTestConfig(FrozenTestConfig):
    docker_network: str
    image_prefix: str
    startup_wait_s: float = Field(gt=0.0)
    cli_timeout_s: float = Field(gt=0.0)
    echo_timeout_s: int = Field(gt=0)
    settle_wait_s: float = Field(gt=0.0)
    watcher_ready_wait_s: float = Field(gt=0.0)
    containers: TestContainersConfig


def load_integration_test_config(path: Path) -> IntegrationTestConfig:
    try:
        raw_config = yaml.safe_load(path.read_text())
        return IntegrationTestConfig.model_validate(raw_config)
    except ValidationError as error:
        problems = "\n".join(f"  {'.'.join(map(str, detail['loc']))}: {detail['msg']}" for detail in error.errors())
        raise SystemExit(f"Invalid {path}:\n{problems}")
