import asyncio
import json
import math
import signal

import psycopg
from aiokafka import AIOKafkaProducer

from shared.config import load_settings
from services.outbox_publisher.repository import (
    get_pending_notifications,
    mark_as_published,
)


# Attente interruptible pour faciliter l'arret du service
async def wait_or_stop(stop_event, delay):

    try:
        await asyncio.wait_for(
            stop_event.wait(),
            timeout=delay,
        )

    except asyncio.TimeoutError:
        pass


# Publication d'un lot de notifications
async def publish_batch(conn, producer, settings, stop_event):

    published_count = 0

    async with conn.transaction():

        notifications = await get_pending_notifications(
            conn,
            settings.outbox_batch_size,
        )

        for event_id, payload in notifications:

            if stop_event.is_set():
                break

            # Publication et attente de la confirmation Kafka
            await asyncio.wait_for(
                producer.send_and_wait(
                    settings.kafka_alert_topic,
                    key=str(event_id).encode("utf-8"),
                    value=json.dumps(payload).encode("utf-8"),
                ),
                timeout=30,
            )

            # Mise a jour apres confirmation Kafka
            updated = await mark_as_published(
                conn,
                event_id,
            )

            if not updated:
                raise RuntimeError(
                    f"Outbox update failed: {event_id}"
                )

            published_count += 1

    # La transaction PostgreSQL est maintenant validee
    return published_count


async def main():

    settings = load_settings()

    # Validation de la configuration
    if settings.outbox_batch_size <= 0:
        raise ValueError("Invalid OUTBOX_BATCH_SIZE")

    for delay in (
        settings.outbox_poll_interval,
        settings.outbox_retry_delay,
    ):
        if not math.isfinite(delay) or delay <= 0:
            raise ValueError("Invalid outbox delay")

    stop_event = asyncio.Event()

    loop = asyncio.get_running_loop()

    # Gestion de l'arret du microservice
    def request_shutdown():

        print("Shutdown requested...", flush=True)
        stop_event.set()

    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, request_shutdown)

    print("Outbox Publisher started", flush=True)

    while not stop_event.is_set():

        producer = AIOKafkaProducer(
            bootstrap_servers=settings.kafka_bootstrap_servers,
            enable_idempotence=True,
            acks="all",
        )

        try:

            await producer.start()

            print("Kafka Producer connected", flush=True)

            async with await psycopg.AsyncConnection.connect(
                settings.postgres_dsn
            ) as conn:

                print("PostgreSQL connected", flush=True)

                while not stop_event.is_set():

                    count = await publish_batch(
                        conn,
                        producer,
                        settings,
                        stop_event,
                    )

                    if count > 0:

                        print(
                            f"Published notifications: {count}",
                            flush=True,
                        )

                    else:

                        await wait_or_stop(
                            stop_event,
                            settings.outbox_poll_interval,
                        )

        except Exception as error:

            print(
                f"Outbox Publisher error: {error}",
                flush=True,
            )

        finally:

            await producer.stop()

            print("Kafka Producer stopped", flush=True)

        if not stop_event.is_set():

            print("Retrying connection...", flush=True)

            await wait_or_stop(
                stop_event,
                settings.outbox_retry_delay,
            )

    print("Graceful shutdown completed", flush=True)


if __name__ == "__main__":

    asyncio.run(main())