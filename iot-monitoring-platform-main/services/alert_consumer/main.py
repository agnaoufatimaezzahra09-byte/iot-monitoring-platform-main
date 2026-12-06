
import asyncio
import signal

import psycopg
from aiokafka import AIOKafkaConsumer
from aiokafka.structs import TopicPartition

from shared.config import load_settings
from shared.telemetry import TelemetryEvent
from services.alert_consumer.detection import detect_anomalies
from services.alert_consumer.repository import (
    save_alert,
    register_message,
)


async def main():

    settings = load_settings()

    # Gestion de l'arrêt propre
    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()

    def request_shutdown():
        print("Shutdown requested...", flush=True)
        stop_event.set()

    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, request_shutdown)

    consumer = AIOKafkaConsumer(
        settings.kafka_telemetry_topic,
        bootstrap_servers=settings.kafka_bootstrap_servers,
        group_id=settings.kafka_alert_group_id,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    )

    try:

        await consumer.start()

        async with await psycopg.AsyncConnection.connect(
            settings.postgres_dsn
        ) as conn:

            print("Alert Consumer started", flush=True)
            print("PostgreSQL connected", flush=True)

            while not stop_event.is_set():

                # Attente limitée des messages Kafka
                batches = await consumer.getmany(
                    timeout_ms=1000,
                    max_records=1
                )

                for messages in batches.values():

                    for message in messages:

                        # Transaction PostgreSQL
                        async with conn.transaction():

                            # Vérification de l'idempotence
                            is_new = await register_message(
                                conn, message
                            )

                            if is_new:

                                # Validation du message
                                event = TelemetryEvent.model_validate_json(
                                    message.value
                                )

                                # Détection des anomalies
                                results = detect_anomalies(event)

                                # Stockage des alertes
                                for result in results:
                                    await save_alert(conn, result)

                            else:

                                print(
                                    f"Duplicate ignored: "
                                    f"{message.topic}/"
                                    f"{message.partition}/"
                                    f"{message.offset}",
                                    flush=True
                                )

                        # Confirmation Kafka après validation SQL
                        partition = TopicPartition(
                            message.topic,
                            message.partition
                        )

                        await consumer.commit({
                            partition: message.offset + 1
                        })

                        if is_new:
                            print(
                                f"Processed event: {event.device_id}",
                                flush=True
                            )

        print("PostgreSQL connection closed", flush=True)

    finally:
        await consumer.stop()
        print("Kafka Consumer stopped", flush=True)
        print("Graceful shutdown completed", flush=True)


if __name__ == "__main__":
    asyncio.run(main())
