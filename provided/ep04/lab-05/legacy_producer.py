"""Provided for Lab 05, Experiment 1.7: an old service that never adopted the serializer."""
from __future__ import annotations

import json
from pathlib import Path

from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import MessageField, SerializationContext

from lab05 import lab04_stream, producer, read_all, recreate_topic, registry, topic_count

SCRATCH = "lab05.scratch"

recreate_topic(SCRATCH)
bad = next(e for e in lab04_stream() if e["currency"] == "usd")
p = producer()
p.produce(SCRATCH, key=bad["card_id"], value=json.dumps(bad).encode())
p.flush(30)
print(f"legacy producer sent currency={bad['currency']!r}: topic holds {topic_count(SCRATCH)} record")

message = read_all(SCRATCH)[0]
print("first 5 bytes:", message.value()[:5].hex(" "))
reader = AvroDeserializer(registry(), Path("schemas/payment_v1.avsc").read_text())
try:
    reader(message.value(), SerializationContext(SCRATCH, MessageField.VALUE))
except Exception as err:
    print(f"Avro reader: {type(err).__name__}: {err}")
