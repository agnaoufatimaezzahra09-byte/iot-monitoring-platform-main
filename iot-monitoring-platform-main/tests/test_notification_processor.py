import asyncio
import os
import sys

from datetime import datetime, timezone
from uuid import uuid4
from unittest.mock import Mock

import psycopg
import pytest

from shared.config import load_settings

from services.notification_consumer.processor import (
    process_notification,
)

from services.notification_consumer.repository import (
    register_notification,
    get_notification,
    increment_attempts,
    acquire_notification_lock,
    release_notification_lock,
)


pytestmark = pytest.mark.skipif(
    os.getenv("RUN_DB_TESTS") != "1",
    reason="Database integration tests disabled",
)


def run_async(coroutine):

    if sys.platform == "win32":
        asyncio.set_event_loop_policy(
            asyncio.WindowsSelectorEventLoopPolicy()
        )

    return asyncio.run(coroutine)


def create_payload(event_id):

    return {
        "event_id": str(event_id),
        "alert_id": 1,
        "device_id": "test-convoyeur-01",
        "alert_type": "TEMPERATURE",
        "previous_severity": "NORMAL",
        "severity": "CRITICAL",
        "value": 95.0,
        "threshold": 85.0,
        "recorded_at": datetime.now(
            timezone.utc
        ).isoformat(),
    }


async def check_processor(scenario):

    settings = load_settings()

    event_id = uuid4()
    payload = create_payload(event_id)

    async with await psycopg.AsyncConnection.connect(
        settings.postgres_dsn,
        autocommit=True,
    ) as conn:

        try:

            if scenario == "success":

                sender = Mock(return_value="SENT")

                result = await process_notification(
                    conn, payload, sender,
                    max_attempts=3,
                    retry_delay=0,
                )

                assert result == "SENT"
                assert sender.call_count == 1

                assert await get_notification(
                    conn, event_id
                ) == ("SENT", 1)

            elif scenario == "retry":

                sender = Mock(
                    side_effect=[
                        RuntimeError("SMTP error"),
                        "SENT",
                    ]
                )

                result = await process_notification(
                    conn, payload, sender,
                    max_attempts=3,
                    retry_delay=0,
                )

                assert result == "SENT"
                assert sender.call_count == 2

                assert await get_notification(
                    conn, event_id
                ) == ("SENT", 2)

            elif scenario == "failure":

                sender = Mock(
                    side_effect=RuntimeError(
                        "SMTP unavailable"
                    )
                )

                result = await process_notification(
                    conn, payload, sender,
                    max_attempts=3,
                    retry_delay=0,
                )

                assert result == "FAILED"
                assert sender.call_count == 3

                assert await get_notification(
                    conn, event_id
                ) == ("FAILED", 3)

            elif scenario == "duplicate":

                sender = Mock(return_value="SENT")

                for _ in range(2):

                    result = await process_notification(
                        conn, payload, sender,
                        max_attempts=3,
                        retry_delay=0,
                    )

                    assert result == "SENT"

                assert sender.call_count == 1

                assert await get_notification(
                    conn, event_id
                ) == ("SENT", 1)

            elif scenario == "recovery":

                await register_notification(
                    conn, event_id
                )

                for _ in range(3):

                    await increment_attempts(
                        conn, event_id, 3
                    )

                sender = Mock(return_value="SENT")

                result = await process_notification(
                    conn, payload, sender,
                    max_attempts=3,
                    retry_delay=0,
                )

                assert result == "FAILED"
                assert sender.call_count == 0

                assert await get_notification(
                    conn, event_id
                ) == ("FAILED", 3)

            elif scenario == "busy":

                sender = Mock(return_value="SENT")

                async with await psycopg.AsyncConnection.connect(
                    settings.postgres_dsn,
                    autocommit=True,
                ) as conn2:

                    assert await acquire_notification_lock(
                        conn2, event_id
                    ) is True

                    try:

                        result = await process_notification(
                            conn, payload, sender,
                            max_attempts=3,
                            retry_delay=0,
                        )

                        assert result == "BUSY"
                        assert sender.call_count == 0

                        assert await get_notification(
                            conn, event_id
                        ) is None

                    finally:

                        await release_notification_lock(
                            conn2, event_id
                        )

        finally:

            # Nettoyage des données de test
            async with conn.cursor() as cur:

                await cur.execute(
                    """
                    DELETE FROM notification_history
                    WHERE event_id = %s
                    """,
                    (event_id,),
                )


@pytest.mark.parametrize(
    "scenario",
    [
        "success",
        "retry",
        "failure",
        "duplicate",
        "recovery",
        "busy",
    ],
)
def test_notification_processor(scenario):

    run_async(check_processor(scenario))