"""Tests for environment-based AWS and mutual-TLS configuration."""

import os
from types import SimpleNamespace

import pytest

from data_producer.config import load_environment
from data_producer.kafka import kafka_config
from data_producer.schema import Registry


def test_load_aws_credentials_from_dotenv(tmp_path, monkeypatch):
    env_file = tmp_path / "credentials.env"
    env_file.write_text(
        "AWS_ACCESS_KEY_ID=test-access-id\n"
        "AWS_SECRET_ACCESS_KEY=test-secret\n"
        "AWS_DEFAULT_REGION=eu-central-1\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("DATA_PRODUCER_ENV_FILE", str(env_file))
    for key in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_DEFAULT_REGION"):
        monkeypatch.delenv(key, raising=False)
    load_environment()
    assert os.environ["AWS_ACCESS_KEY_ID"] == "test-access-id"
    assert os.environ["AWS_SECRET_ACCESS_KEY"] == "test-secret"
    assert os.environ["AWS_DEFAULT_REGION"] == "eu-central-1"


def test_dotenv_does_not_override_existing_environment(tmp_path, monkeypatch):
    env_file = tmp_path / ".env"
    env_file.write_text("AWS_ACCESS_KEY_ID=from-file\n", encoding="utf-8")
    monkeypatch.setenv("DATA_PRODUCER_ENV_FILE", str(env_file))
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "from-shell")
    load_environment()
    assert os.environ["AWS_ACCESS_KEY_ID"] == "from-shell"


def test_kafka_mtls_from_environment(monkeypatch):
    monkeypatch.setenv("KAFKA_SSL_CERTIFICATE_LOCATION", "/tls/kafka-client.crt")
    monkeypatch.setenv("KAFKA_SSL_KEY_LOCATION", "/tls/kafka-client.key")
    monkeypatch.setenv("KAFKA_SSL_CA_LOCATION", "/tls/kafka-ca.crt")
    monkeypatch.setenv("KAFKA_SSL_KEY_PASSWORD", "test-password")
    monkeypatch.delenv("KAFKA_SECURITY_PROTOCOL", raising=False)
    result = kafka_config("broker.example:9093")
    assert result["security.protocol"] == "SSL"
    assert result["ssl.certificate.location"] == "/tls/kafka-client.crt"
    assert result["ssl.key.location"] == "/tls/kafka-client.key"
    assert result["ssl.ca.location"] == "/tls/kafka-ca.crt"
    assert result["ssl.key.password"] == "test-password"


def test_kafka_certificate_requires_key(monkeypatch):
    monkeypatch.setenv("KAFKA_SSL_CERTIFICATE_LOCATION", "/tls/client.crt")
    monkeypatch.delenv("KAFKA_SSL_KEY_LOCATION", raising=False)
    with pytest.raises(ValueError, match="both a client certificate and private key"):
        kafka_config("localhost:9092")


def test_kafka_certificate_rejects_plaintext(monkeypatch):
    monkeypatch.setenv("KAFKA_SSL_CERTIFICATE_LOCATION", "/tls/client.crt")
    monkeypatch.setenv("KAFKA_SSL_KEY_LOCATION", "/tls/client.key")
    monkeypatch.setenv("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT")
    with pytest.raises(ValueError, match="SSL or SASL_SSL"):
        kafka_config("localhost:9092")


def test_kafka_mtls_combined_with_sasl_ssl(monkeypatch):
    monkeypatch.setenv("KAFKA_SSL_CERTIFICATE_LOCATION", "/tls/client.crt")
    monkeypatch.setenv("KAFKA_SSL_KEY_LOCATION", "/tls/client.key")
    monkeypatch.setenv("KAFKA_SECURITY_PROTOCOL", "SASL_SSL")
    assert kafka_config("localhost:9093")["security.protocol"] == "SASL_SSL"


def test_schema_registry_mtls_sslcontext(monkeypatch):
    captured = {}

    def fake_context(*, cafile=None):
        captured["cafile"] = cafile

        def load_cert_chain(*, certfile, keyfile, password):
            captured.update(certfile=certfile, keyfile=keyfile, password=password)

        return SimpleNamespace(load_cert_chain=load_cert_chain)

    monkeypatch.setenv("SCHEMA_REGISTRY_SSL_CERTIFICATE_LOCATION", "/tls/sr-client.crt")
    monkeypatch.setenv("SCHEMA_REGISTRY_SSL_KEY_LOCATION", "/tls/sr-client.key")
    monkeypatch.setenv("SCHEMA_REGISTRY_SSL_CA_LOCATION", "/tls/sr-ca.crt")
    monkeypatch.setenv("SCHEMA_REGISTRY_SSL_KEY_PASSWORD", "encrypted-key-password")
    monkeypatch.setattr("data_producer.schema.ssl.create_default_context", fake_context)
    registry = Registry("https://registry.example.com")
    assert registry.verify is not True
    assert captured == {
        "cafile": "/tls/sr-ca.crt",
        "certfile": "/tls/sr-client.crt",
        "keyfile": "/tls/sr-client.key",
        "password": "encrypted-key-password",
    }


def test_schema_registry_rejects_incomplete_client_certificate(monkeypatch):
    monkeypatch.setenv("SCHEMA_REGISTRY_SSL_CERTIFICATE_LOCATION", "/tls/client.crt")
    monkeypatch.delenv("SCHEMA_REGISTRY_SSL_KEY_LOCATION", raising=False)
    with pytest.raises(ValueError, match="both a client certificate and private key"):
        Registry("https://registry.example.com")


def test_schema_registry_requires_https_for_mtls(monkeypatch):
    monkeypatch.setenv("SCHEMA_REGISTRY_SSL_CERTIFICATE_LOCATION", "/tls/client.crt")
    monkeypatch.setenv("SCHEMA_REGISTRY_SSL_KEY_LOCATION", "/tls/client.key")
    with pytest.raises(ValueError, match="https://"):
        Registry("http://registry.example.com")


@pytest.mark.parametrize(("url", "credentials"), [
    ("http://registry.example.com", ("user", "password")),
    ("http://user:password@registry.example.com", ()),
])
def test_schema_registry_requires_https_for_basic_auth(url, credentials):
    with pytest.raises(ValueError, match="Basic Auth requires an https:// URL"):
        Registry(url, *credentials)


def test_kafka_ca_only_uses_ssl(monkeypatch):
    monkeypatch.delenv("KAFKA_SSL_CERTIFICATE_LOCATION", raising=False)
    monkeypatch.delenv("KAFKA_SSL_KEY_LOCATION", raising=False)
    monkeypatch.delenv("KAFKA_SECURITY_PROTOCOL", raising=False)
    monkeypatch.setenv("KAFKA_SSL_CA_LOCATION", "/tls/ca.pem")
    assert kafka_config("localhost:9093")["security.protocol"] == "SSL"


def test_kafka_ca_rejects_plaintext(monkeypatch):
    monkeypatch.delenv("KAFKA_SSL_CERTIFICATE_LOCATION", raising=False)
    monkeypatch.delenv("KAFKA_SSL_KEY_LOCATION", raising=False)
    monkeypatch.setenv("KAFKA_SSL_CA_LOCATION", "/tls/ca.pem")
    monkeypatch.setenv("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT")
    with pytest.raises(ValueError, match="TLS configuration requires"):
        kafka_config("localhost:9092")
