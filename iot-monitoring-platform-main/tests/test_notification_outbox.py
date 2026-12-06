import asyncio
import os
import sys

from datetime import datetime, timezone
from uuid import uuid4

import psycopg
import pytest

from shared.config import load_settings
from services.alert_consumer.repository import save_alert


# Creation d'une mesure de test
def create_result(device_id, severity):

    values = {
        "NORMAL": (25.0, None),
        "WARNING": (75.0, 70.0),
        "CRITICAL": (95.0, 85.0),
    }

    value, threshold = values[severity]

    return {
        "device_id": device_id,
        "alert_type": "TEMPERATURE",
        "severity": severity,
        "value": value,
        "threshold": threshold,
        "recorded_at": datetime.now(timezone.utc),
    }


# Compter les notifications d'un equipement
async def count_notifications(conn, device_id):

    async with conn.cursor() as cur:

        await cur.execute(
            """
            SELECT COUNT(*)
            FROM notification_outbox
            WHERE payload->>'device_id' = %s
            """,
            (device_id,),
        )

        return (await cur.fetchone())[0]


# Tester une sequence de transitions
async def check_transitions(sequence, expected):

    settings = load_settings()

    device_id = f"test-{uuid4().hex}"

    async with await psycopg.AsyncConnection.connect(
        settings.postgres_dsn
    ) as conn:

        try:

            for severity, expected_count in zip(
                sequence, expected
            ):

                async with conn.transaction():

                    result = create_result(
                        device_id, severity
                    )

                    await save_alert(conn, result)

                    count = await count_notifications(
                        conn, device_id
                    )

                    print(
                        f"{severity}: "
                        f"{count} notification(s)"
                    )

                    assert count == expected_count

        finally:

            # Nettoyage des donnees de test
            async with conn.transaction():

                await conn.execute(
                    """
                    DELETE FROM notification_outbox
                    WHERE payload->>'device_id' = %s
                    """,
                    (device_id,),
                )

                await conn.execute(
                    """
                    DELETE FROM alerts
                    WHERE device_id = %s
                    """,
                    (device_id,),
                )


# Execution compatible avec Windows
def run_async(coroutine):

    if sys.platform == "win32":
        asyncio.set_event_loop_policy(
            asyncio.WindowsSelectorEventLoopPolicy()
        )

    asyncio.run(coroutine)


# Tests necessitant PostgreSQL
pytestmark = pytest.mark.skipif(
    os.getenv("RUN_DB_TESTS") != "1",
    reason="PostgreSQL integration test",
)


def test_normal_to_warning():

    run_async(
        check_transitions(
            ["NORMAL", "WARNING"],
            [0, 0],
        )
    )


def test_normal_to_critical():

    run_async(
        check_transitions(
            ["NORMAL", "CRITICAL"],
            [0, 1],
        )
    )


def test_warning_to_critical():

    run_async(
        check_transitions(
            ["WARNING", "CRITICAL"],
            [0, 1],
        )
    )


def test_no_duplicate_critical():

    run_async(
        check_transitions(
            ["CRITICAL", "CRITICAL", "CRITICAL"],
            [1, 1, 1],
        )
    )


def test_new_critical_after_resolution():

    run_async(
        check_transitions(
            ["CRITICAL", "NORMAL", "CRITICAL"],
            [1, 1, 2],
        )
    )


def test_new_critical_after_warning():

    run_async(
        check_transitions(
            ["CRITICAL", "WARNING", "CRITICAL"],
            [1, 1, 2],
        )
    )

# Verification de l'atomicite du Transactional Outbox
async def check_rollback():

    settings = load_settings()
    device_id = f"test-rollback-{uuid4().hex}"

    async with await psycopg.AsyncConnection.connect(
        settings.postgres_dsn
    ) as conn:

        try:

            # Simulation d'une erreur avant COMMIT
            with pytest.raises(RuntimeError):

                async with conn.transaction():

                    result = create_result(
                        device_id, "CRITICAL"
                    )

                    await save_alert(conn, result)

                    count = await count_notifications(
                        conn, device_id
                    )

                    assert count == 1

                    print("Notification creee avant rollback")

                    raise RuntimeError("Panne simulee")

            # Verification apres ROLLBACK
            async with conn.transaction():

                count = await count_notifications(
                    conn, device_id
                )

                async with conn.cursor() as cur:

                    await cur.execute(
                        """
                        SELECT COUNT(*)
                        FROM alerts
                        WHERE device_id = %s
                        """,
                        (device_id,),
                    )

                    alert_count = (await cur.fetchone())[0]

                print(f"Alertes apres rollback: {alert_count}")
                print(f"Notifications apres rollback: {count}")

                assert alert_count == 0
                assert count == 0

        finally:

            async with conn.transaction():

                await conn.execute(
                    """
                    DELETE FROM notification_outbox
                    WHERE payload->>'device_id' = %s
                    """,
                    (device_id,),
                )

                await conn.execute(
                    """
                    DELETE FROM alerts
                    WHERE device_id = %s
                    """,
                    (device_id,),
                )


def test_transactional_outbox_rollback():

    run_async(check_rollback())