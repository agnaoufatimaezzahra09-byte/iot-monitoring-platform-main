from uuid import uuid4
from psycopg.types.json import Jsonb


async def save_alert(conn, result):

    async with conn.cursor() as cur:

        # 1. Recuperer l'ancienne severite
        await cur.execute(
            """
            SELECT severity
            FROM alerts
            WHERE device_id = %s
              AND alert_type = %s
              AND status = 'ACTIVE'
            FOR UPDATE
            """,
            (
                result["device_id"],
                result["alert_type"],
            ),
        )

        previous_alert = await cur.fetchone()

        previous_severity = (
            previous_alert[0]
            if previous_alert
            else "NORMAL"
        )

        # 2. Retour a la normale
        if result["severity"] == "NORMAL":

            await cur.execute(
                """
                UPDATE alerts
                SET status = 'RESOLVED',
                    resolved_at = %s
                WHERE device_id = %s
                  AND alert_type = %s
                  AND status = 'ACTIVE'
                """,
                (
                    result["recorded_at"],
                    result["device_id"],
                    result["alert_type"],
                ),
            )

        # 3. WARNING ou CRITICAL
        else:

            message = (
                f"{result['alert_type']} "
                f"{result['severity']}: "
                f"{result['value']} "
                f"(threshold: {result['threshold']})"
            )

            await cur.execute(
                """
                INSERT INTO alerts (
                    device_id,
                    alert_type,
                    severity,
                    value,
                    threshold,
                    message,
                    recorded_at,
                    status
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, 'ACTIVE')

                ON CONFLICT (device_id, alert_type)
                WHERE status = 'ACTIVE'

                DO UPDATE SET
                    severity = EXCLUDED.severity,
                    value = EXCLUDED.value,
                    threshold = EXCLUDED.threshold,
                    message = EXCLUDED.message

                RETURNING id
                """,
                (
                    result["device_id"],
                    result["alert_type"],
                    result["severity"],
                    result["value"],
                    result["threshold"],
                    message,
                    result["recorded_at"],
                ),
            )

            alert_id = (await cur.fetchone())[0]

            # 4. Detection d'une transition vers CRITICAL
            if (
                result["severity"] == "CRITICAL"
                and previous_severity != "CRITICAL"
            ):

                event_id = uuid4()

                payload = {
                    "event_id": str(event_id),
                    "alert_id": alert_id,
                    "device_id": result["device_id"],
                    "alert_type": result["alert_type"],
                    "previous_severity": previous_severity,
                    "severity": result["severity"],
                    "value": result["value"],
                    "threshold": result["threshold"],
                    "message": message,
                    "recorded_at": result["recorded_at"].isoformat(),
                }

                # 5. Enregistrement dans Transactional Outbox
                await cur.execute(
                    """
                    INSERT INTO notification_outbox (
                        event_id,
                        alert_id,
                        payload
                    )
                    VALUES (%s, %s, %s)
                    """,
                    (
                        event_id,
                        alert_id,
                        Jsonb(payload),
                    ),
                )


# Gestion des messages Kafka dupliques
async def register_message(conn, message):

    async with conn.cursor() as cur:

        await cur.execute(
            """
            INSERT INTO alert_processed_messages (
                topic,
                partition_id,
                message_offset
            )
            VALUES (%s, %s, %s)

            ON CONFLICT (
                topic,
                partition_id,
                message_offset
            )
            DO NOTHING

            RETURNING message_offset
            """,
            (
                message.topic,
                message.partition,
                message.offset,
            ),
        )

        return await cur.fetchone() is not None