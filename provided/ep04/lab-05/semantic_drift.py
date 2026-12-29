"""Provided for Lab 05, Chapter 3: two checkout releases that use the same schema.

Release 2.4 writes `amount` in dollars. Release 2.5 writes the same payments in cents.

    python semantic_drift.py --release 2.4     start with an empty topic, send 500 payments
    python semantic_drift.py --release 2.5     send the same 500 payments again, in cents
"""
from __future__ import annotations

import argparse
from pathlib import Path

from confluent_kafka.schema_registry import Schema
from confluent_kafka.serialization import MessageField, SerializationContext

from lab05 import (SUBJECT, TOPIC, producer, recreate_topic, registry, require_schema, to_record,
                   valid_payments)
from produce_v1 import make_serializer

SCHEMA = "schemas/payment_v2.avsc"
RELEASES = {"2.4": "dollars", "2.5": "cents"}


def release_records(release: str, count: int = 500) -> list[dict]:
    """The records that one release writes. Only the unit of `amount` differs."""
    factor = 100 if RELEASES[release] == "cents" else 1
    records = [to_record(e, merchant_category="grocery") for e in valid_payments(count)]
    return [{**r, "amount": round(r["amount"] * factor, 2)} for r in records]


def send_release(topic: str, release: str, count: int = 500) -> dict:
    """Send one release's records, each with a `release` header."""
    client = registry()
    schema = Schema(Path(SCHEMA).read_text(), "AVRO")
    compatible = client.test_compatibility(f"{topic}-value", schema)
    serializer = make_serializer(client, SCHEMA)
    ctx = SerializationContext(topic, MessageField.VALUE)
    p, sent, errors = producer(), 0, 0
    for record in release_records(release, count):
        try:
            value = serializer(record, ctx)
        except (ValueError, TypeError):
            errors += 1
            continue
        p.produce(topic, key=record["card_id"], value=value, headers=[("release", release.encode())])
        sent += 1
    p.flush(30)
    return {"compatible": compatible, "sent": sent, "serialization_errors": errors}


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--release", choices=RELEASES, required=True)
    release = ap.parse_args().release
    require_schema(registry(), SUBJECT, SCHEMA, "evolve_schema.py")
    if release == "2.4":
        recreate_topic(TOPIC)
    r = send_release(TOPIC, release)
    print(f"checkout {release}: compatible={r['compatible']} sent={r['sent']} "
          f"serialization_errors={r['serialization_errors']}")
