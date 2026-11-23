import json
import logging
from contextlib import asynccontextmanager

from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaError
from fastapi import FastAPI, HTTPException, Request, status

from shared.config import load_settings
from shared.telemetry import TelemetryInput, create_event


settings = load_settings()
logger = logging.getLogger("telemetry_ingestion")


@asynccontextmanager
async def lifespan(app: FastAPI):
    producer = AIOKafkaProducer(
        bootstrap_servers=settings.kafka_bootstrap_servers,
    )
    await producer.start()
    app.state.kafka_producer = producer
    try:
        yield
    finally:
        await producer.stop()


app = FastAPI(title="Telemetry Ingestion Service", lifespan=lifespan)


@app.get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok"}


@app.post("/telemetry", status_code=status.HTTP_202_ACCEPTED)
async def ingest_telemetry(
    telemetry: TelemetryInput,
    request: Request,
) -> dict[str, str]:
    event = create_event(telemetry)
    message = json.dumps(event.model_dump(mode="json")).encode("utf-8")
    key = event.device_id.encode("utf-8")

    producer: AIOKafkaProducer = request.app.state.kafka_producer
    try:
        await producer.send_and_wait(
            settings.kafka_telemetry_topic,
            value=message,
            key=key,
        )
    except KafkaError as error:
        logger.error("Kafka publish failed for %s: %s", event.device_id, error)
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Message broker unavailable, retry later",
        ) from error

    logger.info(
        "accepted device=%s temp=%.2f hum=%.2f",
        event.device_id,
        event.temperature,
        event.humidity,
    )
    return {"status": "accepted", "device_id": event.device_id}