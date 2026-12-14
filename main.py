"""CLI entry point for starting one entity container (cloud_service, robot, or user).

Assumptions:
- Each Docker role image copies only common/ plus its own entity package, so entity
  managers are imported lazily inside the match branches.
- Runtime configuration is split between config/system_config.yaml and each entity's
  own *_config.yaml file.
"""

import argparse
import signal
from pathlib import Path

from common.system_config import SystemConfig, load_config
from common.system_data_types import EntityType

SYSTEM_CONFIG_PATH = Path("config/system_config.yaml")
CLOUD_CONFIG_PATH = Path("config/cloud_service_config.yaml")
ROBOT_CONFIG_PATH = Path("config/robot_config.yaml")
USER_CONFIG_PATH = Path("config/user_config.yaml")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Start one entity of the robot data channel system.")
    parser.add_argument(
        "--entity",
        type=EntityType,
        choices=list(EntityType),
        required=True,
        help="entity to run: cloud_service, robot, or user",
    )
    parser.add_argument(
        "--robot-id",
        type=str,
        default=None,
        help="optional robot identifier override (defaults to config/robot_config.yaml)",
    )
    parser.add_argument(
        "--user-id",
        type=str,
        default=None,
        help="optional user identifier override (defaults to config/user_config.yaml)",
    )
    return parser.parse_args()


def main() -> None:
    if hasattr(signal, "SIGIO"):
        signal.signal(signal.SIGIO, signal.SIG_IGN)
    args = parse_args()
    entity_type: EntityType = args.entity
    system_config = load_config(SystemConfig, SYSTEM_CONFIG_PATH)
    match entity_type:
        case EntityType.CLOUD_SERVICE:
            from cloud_service.cloud_data_types import CloudServiceConfig
            from cloud_service.cloud_session_manager import CloudSessionManager

            cloud_config = load_config(CloudServiceConfig, CLOUD_CONFIG_PATH)
            CloudSessionManager(system_config, cloud_config).run()
        case EntityType.ROBOT:
            from robot.robot_data_types import RobotConfig
            from robot.robot_session_manager import RobotSessionManager

            robot_config = load_config(RobotConfig, ROBOT_CONFIG_PATH)
            RobotSessionManager(system_config, robot_config, robot_id_override=args.robot_id).run()
        case EntityType.USER:
            from user.user_data_types import UserConfig
            from user.user_session_manager import UserSessionManager

            user_config = load_config(UserConfig, USER_CONFIG_PATH)
            UserSessionManager(system_config, user_config, user_id_override=args.user_id).run()


if __name__ == "__main__":
    main()
