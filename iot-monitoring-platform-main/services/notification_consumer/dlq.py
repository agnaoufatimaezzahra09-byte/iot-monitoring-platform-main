
import base64
import json

from datetime import datetime, timezone


def encode_bytes(value):
    """Preserve the original Kafka bytes."""

    if value is None:
        return None

    return base64.b64encode(value).decode("ascii")


def build_dlq_payload(message, error):
    """Build a record describing the rejected message."""

    return {
        "source_topic": message.topic,
        "source_partition": message.partition,
        "source_offset": message.offset,
        "original_key_base64": encode_bytes(message.key),
        "original_value_base64": encode_bytes(message.value),
        "error_type": type(error).__name__,
        "error_message": str(error),
        "failed_at": datetime.now(timezone.utc).isoformat(),
    }


async def publish_to_dlq(
    producer,
    dlq_topic,
    message,
    error,
):
    """Publish an invalid message to the DLQ."""

    payload = build_dlq_payload(message, error)

    dlq_key = (
        f"{message.topic}:"
        f"{message.partition}:"
        f"{message.offset}"
    )

    await producer.send_and_wait(
        dlq_topic,
        key=dlq_key.encode("utf-8"),
        value=json.dumps(
            payload,
            ensure_ascii=False,
        ).encode("utf-8"),
    )

    print(
        f"Invalid message published to DLQ: "
        f"{dlq_key}",
        flush=True,
    )
