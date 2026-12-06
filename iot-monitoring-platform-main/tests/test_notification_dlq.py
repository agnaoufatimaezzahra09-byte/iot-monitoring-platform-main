
import asyncio
import base64
import json

from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from services.notification_consumer.dlq import (
    encode_bytes,
    build_dlq_payload,
    publish_to_dlq,
)


def create_message(key=b"invalid-key", value=b"invalid-json"):
    return SimpleNamespace(
        topic="alerts.critical",
        partition=1,
        offset=25,
        key=key,
        value=value,
    )


# Test 1 : Encodage Base64
def test_encode_bytes():

    original = b"invalid-json"

    encoded = encode_bytes(original)

    assert base64.b64decode(encoded) == original


# Test 2 : Valeur absente
def test_encode_none():

    assert encode_bytes(None) is None


# Test 3 : Construction du message DLQ
def test_build_dlq_payload():

    message = create_message()
    error = ValueError("Invalid JSON")

    payload = build_dlq_payload(message, error)

    assert payload["source_topic"] == "alerts.critical"
    assert payload["source_partition"] == 1
    assert payload["source_offset"] == 25
    assert payload["error_type"] == "ValueError"
    assert payload["error_message"] == "Invalid JSON"
    assert "failed_at" in payload

    assert base64.b64decode(
        payload["original_key_base64"]
    ) == message.key

    assert base64.b64decode(
        payload["original_value_base64"]
    ) == message.value


# Test 4 : Conservation des bytes UTF-8 invalides
def test_invalid_utf8_preserved():

    original = b"\xff\xfe\x80"

    message = create_message(value=original)

    payload = build_dlq_payload(
        message,
        ValueError("Invalid encoding"),
    )

    restored = base64.b64decode(
        payload["original_value_base64"]
    )

    assert restored == original


# Test 5 : Message sans cle ni valeur
def test_missing_key_and_value():

    message = create_message(
        key=None,
        value=None,
    )

    payload = build_dlq_payload(
        message,
        ValueError("Missing Kafka value"),
    )

    assert payload["original_key_base64"] is None
    assert payload["original_value_base64"] is None


# Test 6 : Publication reussie
def test_publish_to_dlq():

    producer = AsyncMock()
    message = create_message()

    asyncio.run(
        publish_to_dlq(
            producer,
            "alerts.critical.dlq",
            message,
            ValueError("Invalid JSON"),
        )
    )

    producer.send_and_wait.assert_awaited_once()

    call = producer.send_and_wait.call_args

    assert call.args[0] == "alerts.critical.dlq"

    assert call.kwargs["key"] == (
        b"alerts.critical:1:25"
    )

    payload = json.loads(
        call.kwargs["value"].decode("utf-8")
    )

    assert payload["source_offset"] == 25
    assert payload["error_type"] == "ValueError"


# Test 7 : Echec de publication Kafka
def test_dlq_publication_failure():

    producer = AsyncMock()

    producer.send_and_wait.side_effect = RuntimeError(
        "Kafka unavailable"
    )

    message = create_message()

    with pytest.raises(
        RuntimeError,
        match="Kafka unavailable",
    ):
        asyncio.run(
            publish_to_dlq(
                producer,
                "alerts.critical.dlq",
                message,
                ValueError("Invalid JSON"),
            )
        )

    producer.send_and_wait.assert_awaited_once()
