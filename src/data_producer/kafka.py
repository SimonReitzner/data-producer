"""Kafka producer and wire-format serialization."""

import io
import json
import os
import struct
import time
from typing import Any

from confluent_kafka import Producer
from fastavro import parse_schema, schemaless_writer

from data_producer.generator import AvroFaker, records
from data_producer.schema import LoadedSchema


class KafkaDeliveryError(RuntimeError):
    """Kafka could not confirm delivery of every queued message."""


def avro_bytes(schema: dict[str, Any], record: dict[str, Any], schema_id: int | None) -> bytes:
    """Encode raw Avro or Confluent wire format (magic byte + 4-byte schema ID)."""
    stream = io.BytesIO()
    schemaless_writer(stream, schema, record)
    payload = stream.getvalue()
    if schema_id is not None:
        return b"\x00" + struct.pack(">I", schema_id) + payload
    return payload


def kafka_config(bootstrap_servers: str, config_file: str | None = None) -> dict[str, Any]:
    config: dict[str, Any] = {
        "bootstrap.servers": bootstrap_servers,
        "client.id": "data-producer",
    }
    from_env = {
        "KAFKA_SECURITY_PROTOCOL": "security.protocol",
        "KAFKA_SASL_MECHANISM": "sasl.mechanism",
        "KAFKA_SASL_USERNAME": "sasl.username",
        "KAFKA_SASL_PASSWORD": "sasl.password",
        "KAFKA_SSL_CA_LOCATION": "ssl.ca.location",
        "KAFKA_SSL_CERTIFICATE_LOCATION": "ssl.certificate.location",
        "KAFKA_SSL_KEY_LOCATION": "ssl.key.location",
        "KAFKA_SSL_KEY_PASSWORD": "ssl.key.password",
    }
    for key, target in from_env.items():
        if value := os.getenv(key):
            config[target] = value
    if config_file:
        with open(config_file, encoding="utf-8") as f:
            overrides = json.load(f)
        if not isinstance(overrides, dict):
            raise ValueError("Kafka config JSON must be an object")
        config.update(overrides)
    cert = config.get("ssl.certificate.location")
    key = config.get("ssl.key.location")
    ca = config.get("ssl.ca.location")
    if bool(cert) != bool(key):
        raise ValueError("Kafka mTLS requires both a client certificate and private key")
    if cert or key or ca:
        protocol = config.get("security.protocol")
        if protocol is None:
            config["security.protocol"] = "SSL"
        elif str(protocol).upper() not in ("SSL", "SASL_SSL"):
            raise ValueError("Kafka TLS configuration requires SSL or SASL_SSL security.protocol")
    return config


def records(generator: AvroFaker, count: int, continuous: bool) -> Iterator[dict[str, Any]]:
    index = 0
    while continuous or index < count:
        yield generator.record()
        index += 1


def publish(
    *,
    source: LoadedSchema,
    generator: AvroFaker,
    topic: str,
    bootstrap_servers: str,
    count: int = 10,
    continuous: bool = False,
    interval_ms: int = 0,
    key_field: str | None = None,
    kafka_config_file: str | None = None,
) -> int:
    parsed_schema = parse_schema(source.schema)
    producer = Producer(kafka_config(bootstrap_servers, kafka_config_file))
    errors: list[str] = []
    pending = 0

    def on_delivery(err: Any, _msg: Any) -> None:
        if err is not None:
            errors.append(str(err))

    try:
        for record in records(generator, count, continuous):
            payload = avro_bytes(parsed_schema, record, source.schema_id)
            key = None
            if key_field:
                if key_field not in record:
                    raise ValueError(f"Kafka key field {key_field!r} is not in the Avro record")
                if record[key_field] is not None:
                    key = str(record[key_field]).encode("utf-8")
            while True:
                try:
                    producer.produce(topic, key=key, value=payload, on_delivery=on_delivery)
                    break
                except BufferError:
                    producer.poll(1)
            pending += 1
            producer.poll(0)
            if errors:
                raise RuntimeError(f"Kafka delivery failed: {errors[0]}")
            if interval_ms:
                time.sleep(interval_ms / 1000)
    finally:
        undelivered = producer.flush(30)
    if undelivered:
        raise RuntimeError(f"Kafka flush timed out with {undelivered} message(s) pending")
    if errors:
        raise RuntimeError(f"Kafka delivery failed: {errors[0]}")
    return pending
