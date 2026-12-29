"""Shared fixtures for the Lab 05 checks. The learner's files come from LAB_DIR, or from the
current folder (run pytest from ~/lab)."""
from __future__ import annotations

import os
import sys
import uuid
from pathlib import Path

import pytest

LAB_DIR = Path(os.environ.get("LAB_DIR", os.getcwd())).resolve()
sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "provided/ep04/lab-05"))
sys.path.insert(0, str(LAB_DIR))

from confluent_kafka.admin import AdminClient  # noqa: E402
from confluent_kafka.schema_registry import Schema  # noqa: E402

from lab05 import BOOTSTRAP, REGISTRY_URL, recreate_topic, registry  # noqa: E402

START = "Start the services: docker compose up -d --wait"


@pytest.fixture(autouse=True)
def _in_lab_dir(monkeypatch):
    """Schema paths in the lab files are relative to the lab folder."""
    monkeypatch.chdir(LAB_DIR)


@pytest.fixture(scope="session")
def client():
    c = registry()
    try:
        c.get_subjects()
    except Exception as err:
        pytest.exit(f"Schema Registry does not answer on {REGISTRY_URL} ({err}). {START}", 2)
    return c


@pytest.fixture(scope="session")
def admin():
    a = AdminClient({"bootstrap.servers": BOOTSTRAP})
    try:
        a.list_topics(timeout=8)
    except Exception as err:
        pytest.exit(f"Kafka does not answer on {BOOTSTRAP} ({err}). {START}", 2)
    return a


@pytest.fixture
def topic(admin, client):
    """A new topic with no subject yet. The topic and its subject go away after the test."""
    name = f"test.lab05.{uuid.uuid4().hex[:8]}"
    recreate_topic(name)
    yield name
    admin.delete_topics([name])[name].result(timeout=15)
    if f"{name}-value" in client.get_subjects():
        client.delete_subject(f"{name}-value")


@pytest.fixture
def add_schema(client):
    """Register one of the learner's schema files under a topic's value subject."""
    def add(topic: str, path: str) -> int:
        return client.register_schema(f"{topic}-value", Schema(Path(path).read_text(), "AVRO"))
    return add
