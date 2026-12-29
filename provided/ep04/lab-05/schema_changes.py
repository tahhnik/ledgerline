"""Provided for Lab 05: the four schema changes that teams asked for.

    python schema_changes.py remove_merchant_id     print one change as a registry request body
"""
from __future__ import annotations

import copy
import json
import sys
from pathlib import Path


def _change(schema: dict, drop: str = "", rename: tuple[str, str] = ("", ""), add: dict | None = None) -> str:
    new = copy.deepcopy(schema)
    new["fields"] = [f for f in new["fields"] if f["name"] != drop]
    for field in new["fields"]:
        if field["name"] == rename[0]:
            field["name"] = rename[1]
    if add:
        new["fields"].append(add)
    return json.dumps(new)


def four_changes(v1_text: str) -> dict[str, str]:
    """Four candidate schemas, each one change away from v1."""
    v1 = json.loads(v1_text)
    return {
        "rename_merchant_id": _change(v1, rename=("merchant_id", "merchant_code")),
        "add_required_field": _change(v1, add={"name": "auth_channel", "type": "string"}),
        "remove_merchant_id": _change(v1, drop="merchant_id"),
        "add_optional_field": _change(v1, add={"name": "merchant_category",
                                               "type": ["null", "string"], "default": None}),
    }


if __name__ == "__main__":
    changes = four_changes(Path("schemas/payment_v1.avsc").read_text())
    if len(sys.argv) != 2 or sys.argv[1] not in changes:
        sys.exit("usage: python schema_changes.py " + "|".join(changes))
    print(json.dumps({"schemaType": "AVRO", "schema": changes[sys.argv[1]]}))
