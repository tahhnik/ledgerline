"""Chapter 4 checks: the gate stops both kinds of bad release and ships the safe ones."""
from __future__ import annotations

import runpy

import pytest

from contract_gate import gate, meaning_problems
from evolve_schema import release_v2
from produce_v1 import SCHEMA_V1
from releases import load


@pytest.fixture
def subject(client, topic, add_schema):
    add_schema(topic, SCHEMA_V1)
    release_v2(client, f"{topic}-value")
    return f"{topic}-value"


@pytest.mark.parametrize("name", ["remove-merchant-id", "replace-amount"])
def test_registry_blocks_a_broken_structure(client, subject, name):
    result = gate(client, subject, load(name))
    assert result["structure"] and not result["meaning"] and not result["shipped"]
    assert client.get_versions(subject) == [1, 2], "a blocked release must not register its schema"


def test_range_check_blocks_cents_in_a_dollar_field(client, subject):
    result = gate(client, subject, load("cents-in-amount"))
    assert not result["structure"] and result["meaning"] and not result["shipped"]


def test_safe_releases_ship(client, subject):
    assert gate(client, subject, load("add-merchant-category"))["shipped"]
    assert gate(client, subject, load("add-amount-cents"))["shipped"]
    assert client.get_versions(subject) == [1, 2, 3]
    assert not gate(client, subject, load("drop-old-amount"))["shipped"]


def test_missing_samples_do_not_pass():
    assert meaning_problems([])


def test_gate_stops_when_v2_is_not_released(client, topic, monkeypatch):
    monkeypatch.setattr("lab05.SUBJECT", f"{topic}-value")
    monkeypatch.setattr("sys.argv", ["contract_gate.py", "remove-merchant-id"])
    with pytest.raises(SystemExit, match="evolve_schema.py"):
        runpy.run_path("contract_gate.py", run_name="__main__")
    assert f"{topic}-value" not in client.get_subjects(), "nothing may ship without a version to compare with"
