"""Provided for Lab 05: connections, the Lab 04 payment stream, and topic plumbing."""
from __future__ import annotations

import sys
import time
from pathlib import Path

from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from confluent_kafka.schema_registry import Schema, SchemaRegistryClient
from confluent_kafka.schema_registry.error import SchemaRegistryError
from ledgerline.contract import CURRENCIES
from ledgerline.generator import GeneratorConfig, generate

BOOTSTRAP = "localhost:9092"
REGISTRY_URL = "http://localhost:8081"
TOPIC = "payments.authorized"
SUBJECT = f"{TOPIC}-value"


def registry() -> SchemaRegistryClient:
    return SchemaRegistryClient({"url": REGISTRY_URL})


def require_schema(client: SchemaRegistryClient, subject: str, schema_path: str, script: str) -> None:
    """Stop with a clear message if an earlier step has not registered this schema yet."""
    try:
        client.lookup_schema(subject, Schema(Path(schema_path).read_text(), "AVRO"))
    except SchemaRegistryError as err:
        if err.http_status_code != 404:
            raise
        sys.exit(f"{schema_path} is not registered under {subject}. Run this first: python {script}")


def producer() -> Producer:
    return Producer({"bootstrap.servers": BOOTSTRAP, "enable.idempotence": True,
                     "partitioner": "murmur2_random"})


def lab04_stream() -> list[dict]:
    """The exact stream from Lab 04, Chapter 3: 1,000 events, 26 with a bad currency."""
    return [r.event for r in generate(GeneratorConfig(n_events=1000, seed=9, bad_rate=0.03))]


def valid_payments(count: int) -> list[dict]:
    """The first `count` events of the same stream whose currency is in the contract."""
    return [e for e in lab04_stream() if e["currency"] in CURRENCIES][:count]


def to_record(event: dict, **extra) -> dict:
    """Map a generated event to the Avro record: `amount` becomes a float, and
    `schema_version` goes away because the schema ID replaces it."""
    record = {k: v for k, v in event.items() if k != "schema_version"}
    return {**record, "amount": float(event["amount"]), **extra}


def recreate_topic(topic: str, partitions: int = 3, timeout: float = 30) -> None:
    """Delete the topic if it exists, create it again, and wait until it accepts writes."""
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    if topic in admin.list_topics(timeout=10).topics:
        admin.delete_topics([topic])[topic].result(timeout=timeout)
    deadline = time.time() + timeout
    last_error: object = "no attempt was made"
    while time.time() < deadline:
        try:
            request = NewTopic(topic, num_partitions=partitions, replication_factor=1)
            admin.create_topics([request])[topic].result(timeout=timeout)
            break
        except Exception as err:  # the old topic can take a moment to disappear
            last_error = err
            time.sleep(0.5)
    else:
        raise TimeoutError(f"could not create {topic} in {timeout:.0f} s: {last_error}")
    while time.time() < deadline:
        meta = admin.list_topics(topic, timeout=5).topics[topic]
        if not meta.error and len(meta.partitions) == partitions and \
                all(p.leader >= 0 for p in meta.partitions.values()):
            return
        time.sleep(0.2)
    raise TimeoutError(f"{topic} has no partition leaders after {timeout:.0f} s")


def _bounds(consumer: Consumer, topic: str) -> dict[int, tuple[int, int]]:
    meta = consumer.list_topics(topic, timeout=10).topics[topic]
    if meta.error:
        raise RuntimeError(f"{topic}: {meta.error}")
    return {p: consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
            for p in meta.partitions}


def open_reader(topic: str, from_end: bool = False) -> Consumer:
    """A consumer on every partition, at the start of the topic or at its current end.
    It uses no consumer group, so there is no rebalance to wait for."""
    consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": "lab05-reader",
                         "enable.auto.commit": False})
    consumer.assign([TopicPartition(topic, p, high if from_end else low)
                     for p, (low, high) in _bounds(consumer, topic).items()])
    return consumer


def read_messages(consumer: Consumer, count: int, timeout: float = 30) -> list:
    """Read exactly `count` messages, or say how many arrived."""
    messages, deadline = [], time.time() + timeout
    while len(messages) < count:
        if time.time() > deadline:
            raise TimeoutError(f"read {len(messages)} of {count} messages in {timeout:.0f} s")
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            raise RuntimeError(msg.error())
        messages.append(msg)
    return messages


def topic_count(topic: str) -> int:
    """How many records the topic holds now."""
    consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": "lab05-count"})
    try:
        return sum(high - low for low, high in _bounds(consumer, topic).values())
    finally:
        consumer.close()


def read_all(topic: str) -> list:
    """Every message in the topic now, from the beginning."""
    consumer = open_reader(topic)
    try:
        return read_messages(consumer, topic_count(topic))
    finally:
        consumer.close()
