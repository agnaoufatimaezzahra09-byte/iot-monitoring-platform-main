import asyncio
import os
import sys
from uuid import uuid4

import psycopg
import pytest

from shared.config import load_settings

from services.notification_consumer.repository import (
    register_notification,
    get_notification,
    increment_attempts,
    mark_as_sent,
    record_failure,
    mark_as_exhausted,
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


async def check_repository(scenario):

    settings = load_settings()

    # Identifiant unique pour chaque test
    event_id = uuid4()

    async with await psycopg.AsyncConnection.connect(
        settings.postgres_dsn
    ) as conn:

        # Annulation des modifications après chaque test
        async with conn.transaction(force_rollback=True):

            await register_notification(conn, event_id)

            assert await get_notification(
                conn, event_id
            ) == ("PENDING", 0)

            if scenario == "registration":
                pass

            elif scenario == "duplicate":

                await register_notification(conn, event_id)

                async with conn.cursor() as cur:

                    await cur.execute(
                        """
                        SELECT COUNT(*)
                        FROM notification_history
                        WHERE event_id = %s
                        """,
                        (event_id,),
                    )

                    result = await cur.fetchone()

                    assert result[0] == 1

            elif scenario == "attempts":

                for expected in (1, 2, 3):

                    result = await increment_attempts(
                        conn, event_id, 3
                    )

                    assert result == expected

                # La quatrième tentative doit être bloquée
                result = await increment_attempts(
                    conn, event_id, 3
                )

                assert result is None

                assert await get_notification(
                    conn, event_id
                ) == ("PENDING", 3)

            elif scenario == "success":

                await increment_attempts(conn, event_id, 3)

                await mark_as_sent(conn, event_id)

                assert await get_notification(
                    conn, event_id
                ) == ("SENT", 1)

                # Aucun nouvel essai après succès
                assert await increment_attempts(
                    conn, event_id, 3
                ) is None

            elif scenario == "failure":

                for attempt in (1, 2, 3):

                    await increment_attempts(
                        conn, event_id, 3
                    )

                    status = await record_failure(
                        conn,
                        event_id,
                        "Simulated SMTP error",
                        3,
                    )

                    expected = (
                        "FAILED" if attempt == 3 else "PENDING"
                    )

                    assert status == expected

                assert await get_notification(
                    conn, event_id
                ) == ("FAILED", 3)

                assert await increment_attempts(
                    conn, event_id, 3
                ) is None

            elif scenario == "recovery":

                # Simulation d'un arrêt après le dernier essai
                for _ in range(3):

                    await increment_attempts(
                        conn, event_id, 3
                    )

                status = await mark_as_exhausted(
                    conn, event_id, 3
                )

                assert status == "FAILED"

                assert await get_notification(
                    conn, event_id
                ) == ("FAILED", 3)


@pytest.mark.parametrize(
    "scenario",
    [
        "registration",
        "duplicate",
        "attempts",
        "success",
        "failure",
        "recovery",
    ],
)
def test_notification_repository(scenario):

    run_async(check_repository(scenario))