async def register_notification(conn, event_id):
    """Register a new notification if it does not exist."""

    async with conn.cursor() as cur:
        await cur.execute(
            """
            INSERT INTO notification_history (
                event_id, status, attempts
            )
            VALUES (%s, 'PENDING', 0)
            ON CONFLICT (event_id) DO NOTHING
            """,
            (event_id,),
        )


async def get_notification(conn, event_id):
    """Retrieve the current notification state."""

    async with conn.cursor() as cur:
        await cur.execute(
            """
            SELECT status, attempts
            FROM notification_history
            WHERE event_id = %s
            """,
            (event_id,),
        )

        return await cur.fetchone()


async def increment_attempts(conn, event_id, max_attempts):

    async with conn.cursor() as cur:

        await cur.execute(
            """
            UPDATE notification_history
            SET attempts = attempts + 1
            WHERE event_id = %s
              AND status = 'PENDING'
              AND attempts < %s
            RETURNING attempts
            """,
            (event_id, max_attempts),
        )

        result = await cur.fetchone()

        return result[0] if result else None


async def mark_as_sent(conn, event_id):
    """Mark a successfully sent notification."""

    async with conn.cursor() as cur:
        await cur.execute(
            """
            UPDATE notification_history
            SET status = 'SENT',
                sent_at = NOW(),
                last_error = NULL
            WHERE event_id = %s
              AND status = 'PENDING'
            """,
            (event_id,),
        )


async def record_failure(
    conn, event_id, error, max_attempts
):
    """Record an error and determine whether to retry."""

    async with conn.cursor() as cur:
        await cur.execute(
            """
            UPDATE notification_history
            SET last_error = %s,
                status = CASE
                    WHEN attempts >= %s THEN 'FAILED'
                    ELSE 'PENDING'
                END
            WHERE event_id = %s
              AND status = 'PENDING'
            RETURNING status
            """,
            (str(error), max_attempts, event_id),
        )

        result = await cur.fetchone()

        return result[0] if result else None


async def mark_as_exhausted(conn, event_id, max_attempts):

    async with conn.cursor() as cur:

        await cur.execute(
            """
            UPDATE notification_history
            SET status = 'FAILED',
                last_error = COALESCE(
                    last_error,
                    'Retry limit reached; delivery outcome unknown'
                )
            WHERE event_id = %s
              AND status = 'PENDING'
              AND attempts >= %s
            RETURNING status
            """,
            (event_id, max_attempts),
        )

        result = await cur.fetchone()

        return result[0] if result else None
async def acquire_notification_lock(conn, event_id):

    async with conn.cursor() as cur:

        await cur.execute(
            """
            SELECT pg_try_advisory_lock(
                hashtextextended(%s, 0)
            )
            """,
            (str(event_id),),
        )

        result = await cur.fetchone()

        return result[0]


async def release_notification_lock(conn, event_id):

    async with conn.cursor() as cur:

        await cur.execute(
            """
            SELECT pg_advisory_unlock(
                hashtextextended(%s, 0)
            )
            """,
            (str(event_id),),
        )

        result = await cur.fetchone()

        return result[0]        