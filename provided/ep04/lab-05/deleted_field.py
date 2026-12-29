"""Provided for Lab 05, Experiment 2.8: delete merchant_id under the default mode, then read
the result with a consumer that still uses v1."""
from __future__ import annotations

from pathlib import Path

from confluent_kafka.schema_registry import Schema
from confluent_kafka.schema_registry.avro import AvroDeserializer, AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext

from lab05 import producer, read_all, recreate_topic, registry, to_record, valid_payments
from schema_changes import four_changes

DEMO = "lab05.deleted-field"

v1 = Path("schemas/payment_v1.avsc").read_text()
without_merchant = four_changes(v1)["remove_merchant_id"]
ctx = SerializationContext(DEMO, MessageField.VALUE)
client = registry()

client.register_schema(f"{DEMO}-value", Schema(v1, "AVRO"))
print("mode:", client.get_compatibility())
client.register_schema(f"{DEMO}-value", Schema(without_merchant, "AVRO"))
print("registry: accepted the schema without merchant_id")

recreate_topic(DEMO)
record = to_record(valid_payments(1)[0])
del record["merchant_id"]
write = AvroSerializer(client, without_merchant,
                       conf={"auto.register.schemas": False})
p = producer()
p.produce(DEMO, value=write(record, ctx))
p.flush(30)

value = read_all(DEMO)[0].value()
new_reader, old_reader = AvroDeserializer(client, without_merchant), AvroDeserializer(client, v1)
print("new reader: decoded", len(new_reader(value, ctx)), "fields")
try:
    old_reader(value, ctx)
    print("v1 reader: decoded the event")
except Exception as err:
    print(f"v1 reader: {type(err).__name__}: {err}")
