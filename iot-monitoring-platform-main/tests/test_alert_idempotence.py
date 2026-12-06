
import asyncio
import os
import sys
from types import SimpleNamespace
from uuid import uuid4

import psycopg
import pytest

from shared.config import load_settings
from services.alert_consumer.repository import register_message


async def check_idempotence():

    settings = load_settings()

    # Simulation d'un message Kafka unique
    message = SimpleNamespace(
        topic=f"test.idempotence.{uuid4().hex}",
        partition=0,
        offset=1
    )

    async with await psycopg.AsyncConnection.connect(
        settings.postgres_dsn
    ) as conn:

        try:

            # Premier traitement
            async with conn.transaction():
                first = await register_message(conn, message)

            # Deuxième traitement après commit
            async with conn.transaction():
                second = await register_message(conn, message)

            print("Premier traitement :", first)
            print("Deuxieme traitement :", second)

            assert first is True
            assert second is False

            print("Test idempotence : SUCCESS")

        finally:

            # Nettoyage des données de test
            async with conn.transaction():
                await conn.execute(
                    """
                    DELETE FROM alert_processed_messages
                    WHERE topic = %s
                    """,
                    (message.topic,)
                )


def run_idempotence():

    # Compatibilité avec Windows
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(
            asyncio.WindowsSelectorEventLoopPolicy()
        )

    asyncio.run(check_idempotence())


@pytest.mark.skipif(
    os.getenv("RUN_DB_TESTS") != "1",
    reason="PostgreSQL integration test"
)
def test_idempotence():
    run_idempotence()


if __name__ == "__main__":
    run_idempotence()
