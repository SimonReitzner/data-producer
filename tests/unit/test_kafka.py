import io
import json
from pathlib import Path
from unittest.mock import Mock

import pytest
from fastavro import parse_schema, schemaless_reader

from data_producer.generator import AvroFaker
from data_producer.kafka import KafkaDeliveryError, avro_bytes, publish
from data_producer.schema import LoadedSchema


SCHEMA = json.loads((Path(__file__).parents[2] / "examples" / "customer.avsc").read_text())


def test_raw_and_confluent_wire_format():
    record = AvroFaker(SCHEMA, seed=1).record()
    parsed = parse_schema(SCHEMA)
    raw = avro_bytes(parsed, record, None)
    framed = avro_bytes(parsed, record, 789)
    assert framed[:5] == b"\x00\x00\x00\x03\x15"
    assert framed[5:] == raw
    assert schemaless_reader(io.BytesIO(raw), parsed) == record


def test_publish_calls_kafka_producer(monkeypatch):
    messages = []
    sleeps = []

    class FakeProducer:
        def __init__(self, config):
            assert config["bootstrap.servers"] == "kafka:9092"

        def produce(self, topic, *, key, value, on_delivery):
            messages.append((topic, key, value))
            on_delivery(None, None)

        def poll(self, timeout):
            pass

        def flush(self, timeout):
            return 0

    monkeypatch.setattr("data_producer.kafka.Producer", FakeProducer)
    monkeypatch.setattr("data_producer.kafka.time.sleep", sleeps.append)
    count = publish(
        source=LoadedSchema(SCHEMA, 1, "example"),
        generator=AvroFaker(SCHEMA, seed=1),
        topic="customers",
        bootstrap_servers="kafka:9092",
        count=3,
        interval_ms=200,
        key_field="customer_id",
    )
    assert count == 3
    assert len(messages) == 3
    assert sleeps == [0.2, 0.2]
    assert all(topic == "customers" and key and value.startswith(b"\x00")
               for topic, key, value in messages)


def test_publish_raises_for_delivery_error_reported_during_flush(monkeypatch):
    producer = Mock()

    def flush(_timeout):
        producer.produce.call_args.kwargs["on_delivery"]("broker rejected record", None)
        return 0

    producer.flush.side_effect = flush
    monkeypatch.setattr("data_producer.kafka.Producer", lambda _config: producer)
    with pytest.raises(KafkaDeliveryError, match="broker rejected record"):
        publish(
            source=LoadedSchema(SCHEMA, None, "example"),
            generator=AvroFaker(SCHEMA, seed=1),
            topic="customers",
            bootstrap_servers="kafka:9092",
            count=1,
        )


def test_publish_raises_when_flush_times_out(monkeypatch):
    producer = Mock()
    producer.flush.return_value = 3
    monkeypatch.setattr("data_producer.kafka.Producer", lambda _config: producer)
    with pytest.raises(KafkaDeliveryError, match="3 message"):
        publish(
            source=LoadedSchema(SCHEMA, None, "example"),
            generator=AvroFaker(SCHEMA, seed=1),
            topic="customers",
            bootstrap_servers="kafka:9092",
            count=1,
        )


def test_publish_rejects_missing_key_field(monkeypatch):
    producer = Mock()
    producer.flush.return_value = 0
    monkeypatch.setattr("data_producer.kafka.Producer", lambda _config: producer)
    with pytest.raises(ValueError, match="missing_field"):
        publish(
            source=LoadedSchema(SCHEMA, None, "example"),
            generator=AvroFaker(SCHEMA, seed=1),
            topic="customers",
            bootstrap_servers="kafka:9092",
            count=1,
            key_field="missing_field",
        )


def test_publish_allows_null_key_field(monkeypatch):
    producer = Mock()
    producer.flush.return_value = 0
    monkeypatch.setattr("data_producer.kafka.Producer", lambda _config: producer)
    nullable_schema = {
        "type": "record",
        "name": "NullableCustomer",
        "fields": [
            {"name": "customer_id", "type": ["null", "string"], "default": None},
        ],
    }

    class NullKeyGenerator:
        def record(self):
            return {"customer_id": None}

    count = publish(
        source=LoadedSchema(nullable_schema, None, "example"),
        generator=NullKeyGenerator(),
        topic="customers",
        bootstrap_servers="kafka:9092",
        count=1,
        key_field="customer_id",
    )
    assert count == 1
    assert producer.produce.call_args.kwargs["key"] is None
