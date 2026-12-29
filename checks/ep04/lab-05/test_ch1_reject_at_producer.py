"""Chapter 1 checks: the producer rejects events that break the schema."""
from __future__ import annotations

import json
from pathlib import Path

import pytest
from confluent_kafka.schema_registry.error import SchemaRegistryError
from confluent_kafka.serialization import MessageField, SerializationContext

from lab05 import lab04_stream, producer, read_all, to_record, topic_count, valid_payments
from ledgerline.contract import CURRENCIES, DEVICES
from produce_v1 import SCHEMA_V1, make_serializer, produce_events, register


def test_v1_schema_matches_the_ledgerline_contract():
    schema = json.loads(Path(SCHEMA_V1).read_text())
    fields = {f["name"]: f["type"] for f in schema["fields"]}
    assert set(fields) == {"event_id", "card_id", "merchant_id", "amount", "currency",
                           "event_time", "device", "country"}
    assert fields["amount"] == "double"
    assert fields["currency"]["symbols"] == list(CURRENCIES)
    assert fields["device"]["symbols"] == list(DEVICES)


def test_serializer_does_not_register_schemas(client, topic):
    ctx = SerializationContext(topic, MessageField.VALUE)
    with pytest.raises(SchemaRegistryError):
        make_serializer(client, SCHEMA_V1)(to_record(valid_payments(1)[0]), ctx)
    assert f"{topic}-value" not in client.get_subjects()


def test_only_valid_payments_reach_the_topic(client, topic):
    schema_id = register(client, f"{topic}-value", SCHEMA_V1)
    result = produce_events(producer(), make_serializer(client, SCHEMA_V1), topic, lab04_stream())
    assert result["sent"] == 974
    assert sum(result["rejected"].values()) == 26
    assert topic_count(topic) == 974
    prefix = b"\x00" + schema_id.to_bytes(4, "big")
    assert all(m.value()[:5] == prefix for m in read_all(topic))
