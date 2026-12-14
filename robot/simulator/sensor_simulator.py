import asyncio
import json
from collections.abc import Callable

from robot.simulator.simulated_jetbot import SimulatedJetBot

DEFAULT_SENSOR_PERIOD_S = 1.0


class SensorSimulator:
    def __init__(self, robot: SimulatedJetBot, sensor_period_s: float = DEFAULT_SENSOR_PERIOD_S) -> None:
        self._robot = robot
        self._sensor_period_s = sensor_period_s
        self._is_running = True

    def stop(self) -> None:
        self._is_running = False

    async def publish_loop(
        self,
        publish_func: Callable[[str], None],
        is_active: Callable[[], bool] | None = None,
    ) -> None:
        should_continue = is_active if is_active is not None else (lambda: self._is_running)
        while should_continue():
            self._robot.step(self._sensor_period_s)
            reading = json.dumps(self._robot.read_sensor_state())
            publish_func(reading)
            await asyncio.sleep(self._sensor_period_s)
