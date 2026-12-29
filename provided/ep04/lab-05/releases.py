"""Provided for Lab 05, Chapter 4: the releases that ask the gate for permission.

Each release brings the schema it wants to use and 500 records from its staging run.
Every release starts from the learner's schemas/payment_v2.avsc.
"""
from __future__ import annotations

import copy
import json
from dataclasses import dataclass
from pathlib import Path

from semantic_drift import SCHEMA, release_records

CENTS = {"name": "amount_cents", "type": ["null", "long"], "default": None}


@dataclass(frozen=True)
class Release:
    name: str
    schema: str
    records: list[dict]


def _cents(record: dict) -> int:
    return round(record["amount"] * 100)


def _without(schema: dict, field: str) -> list[dict]:
    return [f for f in schema["fields"] if f["name"] != field]


def load(name: str) -> Release:
    schema = json.loads(Path(SCHEMA).read_text())
    records = copy.deepcopy(release_records("2.4"))
    if name == "remove-merchant-id":
        schema["fields"] = _without(schema, "merchant_id")
        for r in records:
            del r["merchant_id"]
    elif name == "cents-in-amount":
        records = release_records("2.5")
    elif name == "add-merchant-category":
        pass  # payment_v2.avsc as it is
    elif name == "replace-amount":
        schema["fields"] = _without(schema, "amount") + [{"name": "amount_cents", "type": "long"}]
        records = [{**{k: v for k, v in r.items() if k != "amount"}, "amount_cents": _cents(r)}
                   for r in records]
    elif name == "add-amount-cents":
        schema["fields"].append(CENTS)
        records = [{**r, "amount_cents": _cents(r)} for r in records]
    elif name == "drop-old-amount":
        schema["fields"] = _without(schema, "amount") + [CENTS]
        records = [{**{k: v for k, v in r.items() if k != "amount"}, "amount_cents": _cents(r)}
                   for r in records]
    else:
        raise SystemExit(f"unknown release {name!r}; choose one of {', '.join(NAMES)}")
    return Release(name, json.dumps(schema), records)


NAMES = ("remove-merchant-id", "cents-in-amount", "add-merchant-category",
         "replace-amount", "add-amount-cents", "drop-old-amount")
