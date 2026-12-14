"""Threshold classifier that enriches raw Robot sensor JSON with a status field.

Assumptions:
- Raw sensor payloads are JSON objects containing a numeric 'state' field.
- Readings within [normal_state_min, normal_state_max] are classified as 'normal';
  readings outside that range are classified as 'warning'.
"""

import json
from typing import Any

from cloud_service.cloud_data_types import SensorAnalyzerConfig

DEFAULT_NORMAL_STATE_MIN = 0.0
DEFAULT_NORMAL_STATE_MAX = 100.0


class SensorAnalyzer:
    def __init__(self, config: SensorAnalyzerConfig | None = None) -> None:
        self._normal_state_min = config.normal_state_min if config is not None else DEFAULT_NORMAL_STATE_MIN
        self._normal_state_max = config.normal_state_max if config is not None else DEFAULT_NORMAL_STATE_MAX

    def analyze(self, raw_payload: str) -> dict[str, Any]:
        data: Any = json.loads(raw_payload)
        if not isinstance(data, dict) or "state" not in data:
            raise ValueError(f"Expected sensor JSON object with 'state', got: {raw_payload}")
        state_value = float(data["state"])
        status = "normal" if self._normal_state_min <= state_value <= self._normal_state_max else "warning"
        processed = dict(data)
        processed["state"] = state_value
        processed["status"] = status
        return processed
