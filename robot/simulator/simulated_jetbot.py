"""Hardware-free JetBot-style differential-drive robot simulator.

Assumptions:
- Because NVIDIA's jetbot package targets Jetson I2C hardware and has no software simulator,
  this class implements the same motor API (forward, backward, left, right, stop, set_motors)
  with 2D differential-drive kinematics.
- Motor commands are clamped to [-1.0, 1.0], and the baseline telemetry 'state' value
  (default 25.5) stays constant alongside pose and motor state for deterministic verification.
"""

import math
from typing import Any

from robot.robot_data_types import RobotSimulatorConfig

DEFAULT_INITIAL_STATE = 25.5
DEFAULT_MAX_LINEAR_SPEED_MPS = 0.5
DEFAULT_MAX_ANGULAR_SPEED_RPS = math.pi / 2.0


class SimulatedJetBot:
    def __init__(self, config: RobotSimulatorConfig | None = None) -> None:
        self._initial_state = config.initial_state if config is not None else DEFAULT_INITIAL_STATE
        self._max_linear_speed_mps = config.max_linear_speed_mps if config is not None else DEFAULT_MAX_LINEAR_SPEED_MPS
        self._max_angular_speed_rps = (
            config.max_angular_speed_rps if config is not None else DEFAULT_MAX_ANGULAR_SPEED_RPS
        )
        self._left_motor = 0.0
        self._right_motor = 0.0
        self._x_m = 0.0
        self._y_m = 0.0
        self._yaw_rad = 0.0
        self._last_command = "stop"

    @property
    def left_motor(self) -> float:
        return self._left_motor

    @property
    def right_motor(self) -> float:
        return self._right_motor

    def forward(self, speed: float = 1.0) -> None:
        clamped = self._clamp(speed)
        self._left_motor = clamped
        self._right_motor = clamped
        self._last_command = "forward"

    def backward(self, speed: float = 1.0) -> None:
        clamped = self._clamp(speed)
        self._left_motor = -clamped
        self._right_motor = -clamped
        self._last_command = "backward"

    def left(self, speed: float = 1.0) -> None:
        clamped = self._clamp(speed)
        self._left_motor = -clamped
        self._right_motor = clamped
        self._last_command = "left"

    def right(self, speed: float = 1.0) -> None:
        clamped = self._clamp(speed)
        self._left_motor = clamped
        self._right_motor = -clamped
        self._last_command = "right"

    def stop(self) -> None:
        self._left_motor = 0.0
        self._right_motor = 0.0
        self._last_command = "stop"

    def set_motors(self, left_speed: float, right_speed: float) -> None:
        self._left_motor = self._clamp(left_speed)
        self._right_motor = self._clamp(right_speed)
        self._last_command = "set_motors"

    def compute_velocity(self) -> tuple[float, float]:
        linear_vel = 0.5 * (self._left_motor + self._right_motor) * self._max_linear_speed_mps
        angular_vel = 0.5 * (self._right_motor - self._left_motor) * self._max_angular_speed_rps
        return linear_vel, angular_vel

    def step(self, dt_s: float) -> None:
        linear_vel, angular_vel = self.compute_velocity()
        self._yaw_rad += angular_vel * dt_s
        self._x_m += linear_vel * math.cos(self._yaw_rad) * dt_s
        self._y_m += linear_vel * math.sin(self._yaw_rad) * dt_s

    def read_sensor_state(self) -> dict[str, Any]:
        return {
            "state": self._initial_state,
            "x": round(self._x_m, 3),
            "y": round(self._y_m, 3),
            "yaw": round(self._yaw_rad, 3),
            "left_motor": round(self._left_motor, 2),
            "right_motor": round(self._right_motor, 2),
            "last_command": self._last_command,
        }

    def _clamp(self, speed: float) -> float:
        return max(-1.0, min(1.0, float(speed)))
