import asyncio
import os
import sys
from uuid import uuid4

import psycopg
import pytest

from shared.config import load_settings

from services.notification_consumer.repository import (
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


async def check_concurrent_lock():

    settings = load_settings()
    event_id = uuid4()

    async with await psycopg.AsyncConnection.connect(
        settings.postgres_dsn,
        autocommit=True,
    ) as conn1:

        async with await psycopg.AsyncConnection.connect(
            settings.postgres_dsn,
            autocommit=True,
        ) as conn2:

            # Consumer 1 obtient le verrou
            assert await acquire_notification_lock(
                conn1, event_id
            ) is True

            # Consumer 2 ne peut pas obtenir le même verrou
            assert await acquire_notification_lock(
                conn2, event_id
            ) is False

            # Consumer 1 libère le verrou
            assert await release_notification_lock(
                conn1, event_id
            ) is True

            # Consumer 2 peut maintenant obtenir le verrou
            assert await acquire_notification_lock(
                conn2, event_id
            ) is True

            assert await release_notification_lock(
                conn2, event_id
            ) is True


async def check_lock_recovery():

    settings = load_settings()
    event_id = uuid4()

    conn1 = await psycopg.AsyncConnection.connect(
        settings.postgres_dsn,
        autocommit=True,
    )

    try:

        assert await acquire_notification_lock(
            conn1, event_id
        ) is True

    finally:

        # Fermeture sans libération explicite du verrou
        await conn1.close()

    async with await psycopg.AsyncConnection.connect(
        settings.postgres_dsn,
        autocommit=True,
    ) as conn2:

        assert await acquire_notification_lock(
            conn2, event_id
        ) is True

        assert await release_notification_lock(
            conn2, event_id
        ) is True


def test_concurrent_lock():

    run_async(check_concurrent_lock())


def test_lock_recovery():

    run_async(check_lock_recovery())