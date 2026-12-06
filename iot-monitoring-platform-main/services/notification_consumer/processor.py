import asyncio
import math

from services.notification_consumer.validation import (
    validate_notification,
)

from services.notification_consumer.repository import (
    register_notification,
    get_notification,
    increment_attempts,
    mark_as_sent,
    record_failure,
    mark_as_exhausted,
    acquire_notification_lock,
    release_notification_lock,
)


async def process_notification(
    conn,
    payload,
    sender,
    max_attempts=3,
    retry_delay=5,
):

    if not conn.autocommit:
        raise ValueError("Autocommit connection required")

    if type(max_attempts) is not int or max_attempts <= 0:
        raise ValueError("Invalid maximum attempts")

    if not math.isfinite(retry_delay) or retry_delay < 0:
        raise ValueError("Invalid retry delay")

    # 1. Validation de l'événement
    event_id = validate_notification(payload)

    # 2. Acquisition du verrou
    locked = await acquire_notification_lock(
        conn, event_id
    )

    if not locked:
        return "BUSY"

    try:

        # 3. Enregistrement de la notification
        await register_notification(conn, event_id)

        while True:

            # 4. Vérification du statut actuel
            status, attempts = await get_notification(
                conn, event_id
            )

            if status in ("SENT", "FAILED"):
                return status

            # 5. Vérification de la limite
            if attempts >= max_attempts:

                await mark_as_exhausted(
                    conn,
                    event_id,
                    max_attempts,
                )

                return "FAILED"

            # 6. Enregistrement durable de la tentative
            attempt = await increment_attempts(
                conn,
                event_id,
                max_attempts,
            )

            if attempt is None:
                raise RuntimeError(
                    "Unable to register attempt"
                )

            print(
                f"Notification {event_id}: "
                f"attempt {attempt}/{max_attempts}",
                flush=True,
            )

            # 7. Envoi de la notification
            try:

                result = await asyncio.to_thread(
                    sender, payload
                )

                if result != "SENT":
                    raise RuntimeError(
                        "Unexpected sending result"
                    )

            except Exception as error:

                # 8. Gestion de l'échec
                status = await record_failure(
                    conn,
                    event_id,
                    type(error).__name__,
                    max_attempts,
                )

                if status == "FAILED":
                    return "FAILED"

                if status != "PENDING":
                    raise RuntimeError(
                        "Unexpected notification status"
                    )

                await asyncio.sleep(retry_delay)

                continue

            # 9. Enregistrement du succès
            await mark_as_sent(conn, event_id)

            return "SENT"

    finally:

        # 10. Libération du verrou
        await release_notification_lock(
            conn, event_id
        )