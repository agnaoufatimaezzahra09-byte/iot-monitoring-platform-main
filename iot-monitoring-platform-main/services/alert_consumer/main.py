import asyncio

from aiokafka import AIOKafkaConsumer

from shared.config import load_settings
from shared.telemetry import TelemetryEvent
from services.alert_consumer.detection import detect_anomalies


async def main():

    settings = load_settings()

    consumer = AIOKafkaConsumer(
        settings.kafka_telemetry_topic,
        bootstrap_servers=settings.kafka_bootstrap_servers,
        group_id=settings.kafka_alert_group_id,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    )

    await consumer.start()

    print("Alert Consumer started", flush=True)

    try:
        async for message in consumer:

            event = TelemetryEvent.model_validate_json(
                message.value
            )

            results = detect_anomalies(event)

            for result in results:
                print(result, flush=True)

    finally:
        await consumer.stop()


if __name__ == "__main__":
    asyncio.run(main())