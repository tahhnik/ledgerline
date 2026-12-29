"""Provided for Lab 05, Chapter 1: look at the bytes that the Avro serializer wrote."""
from __future__ import annotations

import json
import statistics

from lab05 import TOPIC, read_all, valid_payments

messages = read_all(TOPIC)
as_json = [len(json.dumps(event).encode()) for event in valid_payments(len(messages))]
print("records read:", len(messages))
print("first 5 bytes:", messages[0].value()[:5].hex(" "))
print("different 5-byte prefixes:", len({m.value()[:5] for m in messages}))
print(f"average size: JSON {statistics.mean(as_json):.0f} bytes, "
      f"Avro {statistics.mean(len(m.value()) for m in messages):.0f} bytes")
