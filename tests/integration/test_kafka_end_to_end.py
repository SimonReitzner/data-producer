"""Publish and consume records through a containerized Kafka broker."""

import io
import json
import struct
import time
from pathlib import Path
from uuid import uuid4

import pytest
from confluent_kafka import Consumer, KafkaException
from fastavro import parse_schema, schemaless_reader, validate
from typer.testing import CliRunner

from data_producer.cli import app
from data_producer.schema import Registry

SCHEMA_PATH = Path(__file__).resolve().parents[2] / "examples" / "customer.avsc"
SCHEMA = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))
RUNNER = CliRunner()


def consume(bootstrap_servers: str, topic: str, expected: int) -> list:
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": f"data-producer-integration-{uuid4().hex}",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    messages = []
    deadline = time.monotonic() + 30
    try:
        consumer.subscribe([topic])
        while len(messages) < expected and time.monotonic() < deadline:
            message = consumer.poll(1)
            if message is None:
                continue
            if message.error():
                raise KafkaException(message.error())
            messages.append(message)
    finally:
        consumer.close()
    assert len(messages) == expected, f"Expected {expected} Kafka records, got {len(messages)}"
    return messages


@pytest.mark.integration
def test_local_schema_raw_avro_to_kafka(redpanda, monkeypatch):
    monkeypatch.delenv("KAFKA_SECURITY_PROTOCOL", raising=False)
    topic = f"local-{uuid4().hex}"
    result = RUNNER.invoke(
        app,
        [
            "--schema-file", str(SCHEMA_PATH),
            "--topic", topic,
            "--bootstrap-servers", redpanda["bootstrap_servers"],
            "--key-field", "customer_id",
            "--count", "3", "--seed", "42",
        ],
    )
    assert result.exit_code == 0, result.output
    for message in consume(redpanda["bootstrap_servers"], topic, 3):
        record = schemaless_reader(io.BytesIO(message.value()), parse_schema(SCHEMA))
        assert validate(record, parse_schema(SCHEMA), raise_errors=True)
        assert message.key().decode() == record["customer_id"]


@pytest.mark.integration
def test_schema_registry_confluent_wire_format(redpanda):
    topic = f"registry-{uuid4().hex}"
    subject = f"{topic}-value"
    registry = Registry(redpanda["registry_url"])
    schema_id = registry.register(subject, SCHEMA)
    assert registry.load(subject).schema_id == schema_id
    result = RUNNER.invoke(
        app,
        [
            "--schema-registry-url", redpanda["registry_url"],
            "--schema-registry-subject", subject,
            "--topic", topic,
            "--bootstrap-servers", redpanda["bootstrap_servers"],
            "--count", "2", "--seed", "7",
        ],
    )
    assert result.exit_code == 0, result.output
    for message in consume(redpanda["bootstrap_servers"], topic, 2):
        value = message.value()
        assert value[0] == 0
        assert struct.unpack(">I", value[1:5])[0] == schema_id
        record = schemaless_reader(io.BytesIO(value[5:]), parse_schema(SCHEMA))
        assert validate(record, parse_schema(SCHEMA), raise_errors=True)


@pytest.mark.integration
def test_registry_stdout_without_kafka(redpanda):
    topic = f"stdout-{uuid4().hex}"
    subject = f"{topic}-value"
    Registry(redpanda["registry_url"]).register(subject, SCHEMA)
    result = RUNNER.invoke(
        app,
        [
            "--schema-registry-url", redpanda["registry_url"],
            "--schema-registry-subject", subject,
            "--output", "stdout", "--count", "2", "--seed", "1",
        ],
    )
    assert result.exit_code == 0, result.output
    lines = result.stdout.splitlines()
    assert len(lines) == 2
    assert all("@" in json.loads(line)["email"] for line in lines)


@pytest.mark.integration
def test_s3_schema_to_kafka(redpanda, rustfs_storage, monkeypatch):
    bucket = f"avro-{uuid4().hex}"
    key = "schemas/customer.avsc"
    rustfs_storage["client"].create_bucket(Bucket=bucket)
    rustfs_storage["client"].put_object(
        Bucket=bucket, Key=key, Body=SCHEMA_PATH.read_bytes()
    )
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "test-access")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "test-secret")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
    monkeypatch.setenv("S3_ENDPOINT_URL", rustfs_storage["endpoint"])
    topic = f"s3-{uuid4().hex}"
    result = RUNNER.invoke(
        app,
        [
            "--schema-s3", f"s3://{bucket}/{key}",
            "--topic", topic,
            "--bootstrap-servers", redpanda["bootstrap_servers"],
            "--count", "2", "--seed", "22",
        ],
    )
    assert result.exit_code == 0, result.output
    messages = consume(redpanda["bootstrap_servers"], topic, 2)
    for message in messages:
        record = schemaless_reader(io.BytesIO(message.value()), parse_schema(SCHEMA))
        assert validate(record, parse_schema(SCHEMA), raise_errors=True)
