from shared.telemetry import TelemetryEvent

# Temperature thresholds
TEMP_WARNING = 70.0
TEMP_CRITICAL = 85.0

# Humidity thresholds
HUM_WARNING = 70.0
HUM_CRITICAL = 85.0


def classify_value(value, warning, critical):
    """Classify a sensor reading."""

    if value >= critical:
        return "CRITICAL", critical

    elif value >= warning:
        return "WARNING", warning

    return "NORMAL", None


def detect_anomalies(event: TelemetryEvent):
    """Analyze temperature and humidity readings."""

    results = []

    sensors = [
        ("TEMPERATURE", event.temperature,
         TEMP_WARNING, TEMP_CRITICAL),

        ("HUMIDITY", event.humidity,
         HUM_WARNING, HUM_CRITICAL),
    ]

    for alert_type, value, warning, critical in sensors:

        severity, threshold = classify_value(
            value, warning, critical
        )

        results.append({
            "device_id": event.device_id,
            "alert_type": alert_type,
            "severity": severity,
            "value": value,
            "threshold": threshold,
            "recorded_at": event.recorded_at,
        })

    return results