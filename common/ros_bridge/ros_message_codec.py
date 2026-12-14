import json
from typing import Any

from diagnostic_msgs.msg import DiagnosticStatus, KeyValue


def _parse_scalar(raw_value: str) -> Any:
    lowered = raw_value.lower()
    if lowered == "true":
        return True
    if lowered == "false":
        return False
    try:
        return int(raw_value)
    except ValueError:
        pass
    try:
        return float(raw_value)
    except ValueError:
        return raw_value


def _extract_summary_message(data: dict[str, Any]) -> str:
    if "event" in data and "command" in data:
        return f"{data['event']} ({data['command']})"
    for key in ("event", "message", "status"):
        if key in data:
            return str(data[key])
    return "telemetry"


def _flatten_key_values(data: dict[str, Any]) -> list[KeyValue]:
    items: list[KeyValue] = []
    for key, value in data.items():
        if key in {"from", "event", "message"}:
            continue
        if isinstance(value, dict):
            for nested_key, nested_value in value.items():
                items.append(KeyValue(key=str(nested_key), value=str(nested_value)))
        else:
            items.append(KeyValue(key=str(key), value=str(value)))
    return items


def json_to_diagnostic_status(node_name: str, payload: str) -> DiagnosticStatus:
    status_message = DiagnosticStatus()
    status_message.name = node_name
    status_message.hardware_id = node_name
    status_message.level = DiagnosticStatus.OK
    try:
        parsed: Any = json.loads(payload)
    except ValueError:
        status_message.message = payload
        return status_message
    if not isinstance(parsed, dict):
        status_message.message = str(parsed)
        return status_message
    if "from" in parsed:
        status_message.name = str(parsed["from"])
    if parsed.get("status") == "warning":
        status_message.level = DiagnosticStatus.WARN
    status_message.message = _extract_summary_message(parsed)
    status_message.values = _flatten_key_values(parsed)
    return status_message


def diagnostic_status_to_json(status_message: Any) -> str:
    reconstructed: dict[str, Any] = {}
    for entry in status_message.values:
        reconstructed[str(entry.key)] = _parse_scalar(str(entry.value))
    if not reconstructed and status_message.message:
        reconstructed["message"] = str(status_message.message)
    return json.dumps(reconstructed)
