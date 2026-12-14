import asyncio
from typing import Any

from launch import LaunchService

from common.helpers import logger
from robot.simulator.turtlesim_launch import generate_launch_description


class TurtlesimLauncher:
    def __init__(self) -> None:
        self._launch_service: Any = None
        self._task: asyncio.Task[Any] | None = None

    def start(self) -> None:
        if self._task is not None and not self._task.done():
            return
        launch_service = LaunchService(noninteractive=True)
        launch_service.include_launch_description(generate_launch_description())
        self._launch_service = launch_service
        self._task = asyncio.create_task(self._run_launch_service(launch_service))
        logger.info("[turtlesim] Launched turtlesim via ROS 2 LaunchService")

    async def stop(self) -> None:
        launch_service = self._launch_service
        task = self._task
        self._launch_service = None
        self._task = None
        if launch_service is not None:
            await launch_service.shutdown()
        if task is not None and not task.done():
            await asyncio.gather(task, return_exceptions=True)
        if launch_service is not None:
            logger.info("[turtlesim] Stopped turtlesim LaunchService")

    async def _run_launch_service(self, launch_service: Any) -> None:
        try:
            await launch_service.run_async(shutdown_when_idle=False)
        except asyncio.CancelledError:
            await launch_service.shutdown()
            raise
        except Exception as error:
            logger.warning(f"[turtlesim] LaunchService exited: {error}")
