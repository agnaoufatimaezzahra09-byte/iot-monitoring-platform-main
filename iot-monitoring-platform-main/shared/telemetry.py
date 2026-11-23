import math
from datetime import datetime, timedelta, timezone

from pydantic import BaseModel, Field, field_validator

MAX_FUTURE_SKEW = timedelta(minutes=5)


class TelemetryInput(BaseModel):
    device_id: str = Field(min_length=1, max_length=100)
    temperature: float = Field(ge=-50, le=150)
    humidity: float = Field(ge=0, le=100)
    recorded_at: datetime

    @field_validator("device_id")
    @classmethod
    def device_id_must_not_be_blank(cls, value: str) -> str:
        value = value.strip()
        if not value:
            raise ValueError("device_id cannot be blank")
        return value

    @field_validator("temperature", "humidity")
    @classmethod
    def value_must_be_finite(cls, value: float) -> float:
        if not math.isfinite(value):
            raise ValueError("value must be a finite number")
        return value

    @field_validator("recorded_at")
    @classmethod
    def recorded_at_must_be_valid(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("recorded_at must include a timezone")
        if value > datetime.now(timezone.utc) + MAX_FUTURE_SKEW:
            raise ValueError("recorded_at cannot be in the future")
        return value


class TelemetryEvent(TelemetryInput):
    ingested_at: datetime

    @field_validator("ingested_at")
    @classmethod
    def ingested_at_must_have_timezone(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("ingested_at must include a timezone")
        return value


def create_event(telemetry: TelemetryInput) -> TelemetryEvent:
    """Add the ingestion timestamp before publishing to Kafka."""
    return TelemetryEvent(
        **telemetry.model_dump(),
        ingested_at=datetime.now(timezone.utc),
    )