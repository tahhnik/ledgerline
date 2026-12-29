"""Chapter 2 checks: compatibility modes, and one v1 reader across a producer upgrade."""
from __future__ import annotations

import json
import runpy
from pathlib import Path

import pytest

from consume_compat import decode_all, make_reader, send
from evolve_schema import SCHEMA_V2, compatibility_table, release_v2
from lab05 import read_all, valid_payments
from produce_v1 import SCHEMA_V1
from schema_changes import four_changes


def test_v2_adds_one_optional_field():
    v1, v2 = (json.loads(Path(p).read_text()) for p in (SCHEMA_V1, SCHEMA_V2))
    assert v2["fields"][:-1] == v1["fields"]
    assert v2["fields"][-1] == {"name": "merchant_category", "type": ["null", "string"], "default": None}


def test_compatibility_table(client, topic, add_schema):
    add_schema(topic, SCHEMA_V1)
    table = compatibility_table(client, f"{topic}-value", four_changes(Path(SCHEMA_V1).read_text()))
    accepted = {name: {mode for mode, ok in row.items() if ok} for name, row in table.items()}
    assert accepted == {
        "rename_merchant_id": set(),
        "add_required_field": {"FORWARD"},
        "remove_merchant_id": {"BACKWARD"},
        "add_optional_field": {"BACKWARD", "FORWARD", "FULL"},
    }
    assert client.get_versions(f"{topic}-value") == [1], "testing a change must not register it"


def test_v1_reader_survives_the_v2_release(client, topic, add_schema):
    v1_id = add_schema(topic, SCHEMA_V1)
    v2_id = release_v2(client, f"{topic}-value")
    assert client.get_compatibility(f"{topic}-value") == "FULL"
    events = valid_payments(200)
    send(client, topic, SCHEMA_V1, events[:100])
    send(client, topic, SCHEMA_V2, events[100:], merchant_category="grocery")
    payments, ids = decode_all(read_all(topic), make_reader(client, SCHEMA_V1), topic)
    assert ids == {v1_id: 100, v2_id: 100}
    assert all("merchant_category" not in p for p in payments)
    assert {p["event_id"] for p in payments} == {e["event_id"] for e in events}


def test_evolve_schema_stops_when_v1_is_not_registered(client, topic, monkeypatch):
    monkeypatch.setattr("lab05.SUBJECT", f"{topic}-value")
    with pytest.raises(SystemExit, match="produce_v1.py"):
        runpy.run_path("evolve_schema.py", run_name="__main__")
    assert f"{topic}-value" not in client.get_subjects()


def test_consume_compat_stops_when_v2_is_not_released(topic, add_schema, monkeypatch):
    add_schema(topic, SCHEMA_V1)
    monkeypatch.setattr("lab05.TOPIC", topic)
    monkeypatch.setattr("lab05.SUBJECT", f"{topic}-value")
    with pytest.raises(SystemExit, match="evolve_schema.py"):
        runpy.run_path("consume_compat.py", run_name="__main__")
