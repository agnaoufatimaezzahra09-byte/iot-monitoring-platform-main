import math

from datetime import datetime
from uuid import UUID


def validate_notification(payload):

    if not isinstance(payload, dict):
        raise ValueError("Invalid notification payload")

    required_fields = [
        "event_id",
        "alert_id",
        "device_id",
        "alert_type",
        "previous_severity",
        "severity",
        "value",
        "threshold",
        "recorded_at",
    ]

    for field in required_fields:

        if field not in payload:
            raise ValueError(f"Missing field: {field}")

    event_id = UUID(str(payload["event_id"]))

    if (
        type(payload["alert_id"]) is not int
        or payload["alert_id"] <= 0
    ):
        raise ValueError("Invalid alert ID")

    device_id = payload["device_id"]

    if (
        not isinstance(device_id, str)
        or not device_id.strip()
        or len(device_id) > 100
    ):
        raise ValueError("Invalid device ID")

    if payload["alert_type"] not in (
        "TEMPERATURE",
        "HUMIDITY",
    ):
        raise ValueError("Invalid alert type")

    if payload["severity"] != "CRITICAL":
        raise ValueError("Notification must be critical")

    if payload["previous_severity"] not in (
        "NORMAL",
        "WARNING",
    ):
        raise ValueError("Invalid severity transition")

    for field in ("value", "threshold"):

        value = payload[field]

        if (
            type(value) not in (int, float)
            or not math.isfinite(value)
        ):
            raise ValueError(f"Invalid numeric field: {field}")

    if payload["value"] < payload["threshold"]:
        raise ValueError("Critical threshold not reached")

    recorded_at = datetime.fromisoformat(
        str(payload["recorded_at"]).replace("Z", "+00:00")
    )

    if recorded_at.utcoffset() is None:
        raise ValueError("Missing timezone")

    return event_id