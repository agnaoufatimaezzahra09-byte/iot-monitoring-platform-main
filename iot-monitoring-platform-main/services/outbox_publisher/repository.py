# Recuperation des notifications en attente
async def get_pending_notifications(conn, limit=10):

    async with conn.cursor() as cur:

        await cur.execute(
            """
            SELECT event_id, payload
            FROM notification_outbox
            WHERE status = 'PENDING'
            ORDER BY created_at ASC, event_id ASC
            LIMIT %s
            FOR UPDATE SKIP LOCKED
            """,
            (limit,),
        )

        return await cur.fetchall()


# Confirmation de la publication dans Kafka
async def mark_as_published(conn, event_id):

    async with conn.cursor() as cur:

        await cur.execute(
            """
            UPDATE notification_outbox
            SET status = 'PUBLISHED',
                published_at = NOW()
            WHERE event_id = %s
              AND status = 'PENDING'
            """,
            (event_id,),
        )

        return cur.rowcount == 1