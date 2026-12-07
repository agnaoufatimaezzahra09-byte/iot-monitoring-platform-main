
import asyncio
import json
import signal
import math

from functools import partial
from uuid import UUID

import psycopg

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from aiokafka.structs import TopicPartition

from shared.config import load_settings

from services.notification_consumer.email_sender import (
    send_email,
)
from services.notification_consumer.processor import (
    process_notification,
)
from services.notification_consumer.validation import (
    validate_notification,
)
from services.notification_consumer.dlq import (
    publish_to_dlq,
)


async def main():

    settings = load_settings()

    # 1. Verification de la configuration
    if settings.notification_mock_mode:
        raise RuntimeError("Mock mode is not implemented")

    dry_run = settings.notification_dry_run

    if settings.notification_max_attempts <= 0:
        raise ValueError("Invalid maximum attempts")

    if (
        not math.isfinite(settings.notification_retry_delay)
        or settings.notification_retry_delay < 0
    ):
        raise ValueError("Invalid retry delay")

    if (
        settings.kafka_alert_topic
        == settings.kafka_alert_dlq_topic
    ):
        raise ValueError("Source and DLQ topics must differ")

    if not dry_run:
        if not all([
            settings.smtp_host,
            settings.smtp_username,
            settings.smtp_password,
            settings.smtp_recipient,
        ]):
            raise RuntimeError("Missing SMTP configuration")

        if not 1 <= settings.smtp_port <= 65535:
            raise ValueError("Invalid SMTP port")

    # 2. Gestion de l'arret propre
    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()

    def request_shutdown():
        print("Shutdown requested...", flush=True)
        stop_event.set()

    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, request_shutdown)

    # 3. Separation des groupes Kafka
    if dry_run:
        group_id = (
            f"{settings.kafka_notification_group_id}-dry-run"
        )
        offset_reset = "earliest"
    else:
        group_id = (
            f"{settings.kafka_notification_group_id}-real"
        )
        offset_reset = "latest"

    # 4. Kafka Consumer
    consumer = AIOKafkaConsumer(
        settings.kafka_alert_topic,
        bootstrap_servers=settings.kafka_bootstrap_servers,
        group_id=group_id,
        enable_auto_commit=False,
        auto_offset_reset=offset_reset,
        max_poll_interval_ms=900000,
    )

    # 5. Kafka Producer pour la DLQ
    producer = AIOKafkaProducer(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        enable_idempotence=True,
        acks="all",
    )

    # 6. Configuration SMTP
    sender = partial(
        send_email,
        smtp_host=settings.smtp_host,
        smtp_port=settings.smtp_port,
        smtp_username=settings.smtp_username,
        smtp_password=settings.smtp_password,
        recipient=settings.smtp_recipient,
        dry_run=dry_run,
    )

    conn = None

    try:

        # 7. Connexion PostgreSQL en mode reel
        if not dry_run:
            conn = await psycopg.AsyncConnection.connect(
                settings.postgres_dsn,
                autocommit=True,
            )

            print("PostgreSQL connected", flush=True)

        # 8. Demarrage des clients Kafka
        await producer.start()
        print("DLQ Producer connected", flush=True)

        await consumer.start()
        print("Kafka Consumer connected", flush=True)

        print("Notification Consumer started", flush=True)
        print(f"Consumer group: {group_id}", flush=True)
        print(
            f"DLQ topic: {settings.kafka_alert_dlq_topic}",
            flush=True,
        )

        if dry_run:
            print("Dry Run mode enabled", flush=True)
        else:
            print("Real SMTP mode enabled", flush=True)

        # 9. Consommation des messages
        while not stop_event.is_set():

            batches = await consumer.getmany(
                timeout_ms=1000,
                max_records=1,
            )

            for messages in batches.values():

                for message in messages:

                    partition = TopicPartition(
                        message.topic,
                        message.partition,
                    )

                    # 10. Validation du message
                    try:

                        if message.value is None:
                            raise ValueError(
                                "Missing Kafka value"
                            )

                        payload = json.loads(
                            message.value.decode("utf-8")
                        )

                        event_id = validate_notification(
                            payload
                        )

                        if message.key is None:
                            raise ValueError(
                                "Missing Kafka key"
                            )

                        kafka_event_id = UUID(
                            message.key.decode("utf-8")
                        )

                        if kafka_event_id != event_id:
                            raise ValueError(
                                "Kafka key does not match event ID"
                            )

                    except (
                        ValueError,
                        TypeError,
                        OverflowError,
                        RecursionError,
                    ) as error:

                        # 11. Publication du message invalide
                        await asyncio.wait_for(
                            publish_to_dlq(
                                producer,
                                settings.kafka_alert_dlq_topic,
                                message,
                                error,
                            ),
                            timeout=30,
                        )

                        # Commit uniquement apres publication
                        await consumer.commit({
                            partition: message.offset + 1
                        })

                        print(
                            "Invalid message quarantined: "
                            f"{message.topic}:"
                            f"{message.partition}:"
                            f"{message.offset}",
                            flush=True,
                        )

                        continue

                    print(
                        f"Received notification: {event_id}",
                        flush=True,
                    )

                    # 12. Mode simulation
                    if dry_run:

                        result = await asyncio.to_thread(
                            sender,
                            payload,
                        )

                        if result != "SIMULATED":
                            raise RuntimeError(
                                "Unexpected simulation result"
                            )

                    # 13. Mode reel
                    else:

                        while not stop_event.is_set():

                            result = await process_notification(
                                conn,
                                payload,
                                sender,
                                max_attempts=(
                                    settings.notification_max_attempts
                                ),
                                retry_delay=(
                                    settings.notification_retry_delay
                                ),
                            )

                            if result != "BUSY":
                                break

                            print(
                                f"Notification {event_id} busy",
                                flush=True,
                            )

                            await asyncio.sleep(2)

                        else:
                            return

                        if result not in ("SENT", "FAILED"):
                            raise RuntimeError(
                                "Unexpected notification status"
                            )

                    # 14. Commit du message valide
                    await consumer.commit({
                        partition: message.offset + 1
                    })

                    print(
                        f"Notification {event_id}: {result}",
                        flush=True,
                    )

    finally:

        # 15. Fermeture propre des connexions
        try:
            await consumer.stop()
            print("Kafka Consumer stopped", flush=True)

        finally:
            try:
                await producer.stop()
                print("DLQ Producer stopped", flush=True)

            finally:
                if conn is not None:
                    await conn.close()
                    print(
                        "PostgreSQL disconnected",
                        flush=True,
                    )

        print("Graceful shutdown completed", flush=True)


if __name__ == "__main__":
    asyncio.run(main())
