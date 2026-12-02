async def save_alert(conn, result):

    async with conn.cursor() as cur:

        # Cas 1 : Retour à la normale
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

        # Cas 2 : WARNING ou CRITICAL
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


# Gestion des messages Kafka dupliqués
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