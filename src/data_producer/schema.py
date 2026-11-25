"""Load Avro schemas from a file, S3, or a Confluent-compatible Schema Registry."""

import json
import os
import ssl
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import quote, unquote, urlparse

import boto3
import httpx


@dataclass(frozen=True)
class LoadedSchema:
    schema: dict[str, Any]
    schema_id: int | None
    origin: str


def _parse_avro_json(content: str | bytes, origin: str) -> dict[str, Any]:
    try:
        parsed = json.loads(content)
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise ValueError(f"Invalid JSON in Avro schema from {origin}: {exc}") from exc
    if not isinstance(parsed, dict):
        raise ValueError(f"Avro schema from {origin} must be a JSON object")
    return parsed


def load_file(path: Path) -> LoadedSchema:
    schema = _parse_avro_json(path.read_text(encoding="utf-8"), str(path))
    return LoadedSchema(schema, None, str(path))


def load_s3(uri: str) -> LoadedSchema:
    parsed = urlparse(uri)
    if parsed.scheme != "s3" or not parsed.netloc or not parsed.path.lstrip("/"):
        raise ValueError("S3 schema URI must have the form s3://bucket/path/schema.avsc")
    key = unquote(parsed.path.lstrip("/"))
    endpoint = os.getenv("S3_ENDPOINT_URL")
    client = boto3.client("s3", endpoint_url=endpoint) if endpoint else boto3.client("s3")
    body = client.get_object(Bucket=parsed.netloc, Key=key)["Body"].read()
    return LoadedSchema(_parse_avro_json(body, uri), None, uri)


class Registry:
    """Minimal Confluent Schema Registry REST client (Avro, standalone schemas)."""

    def __init__(
        self, url: str, username: str | None = None, password: str | None = None
    ) -> None:
        if not url:
            raise ValueError("Schema Registry URL is required")
        if bool(username) != bool(password):
            raise ValueError("Specify both SCHEMA_REGISTRY_USERNAME and SCHEMA_REGISTRY_PASSWORD")
        self.url = url.rstrip("/")
        self.auth = (username, password) if username else None
        parsed_url = httpx.URL(self.url)
        if (self.auth or parsed_url.userinfo) and parsed_url.scheme != "https":
            raise ValueError("Schema Registry Basic Auth requires an https:// URL")
        certificate = os.getenv("SCHEMA_REGISTRY_SSL_CERTIFICATE_LOCATION")
        key = os.getenv("SCHEMA_REGISTRY_SSL_KEY_LOCATION")
        ca = os.getenv("SCHEMA_REGISTRY_SSL_CA_LOCATION")
        key_password = os.getenv("SCHEMA_REGISTRY_SSL_KEY_PASSWORD")
        if bool(certificate) != bool(key):
            raise ValueError("Schema Registry mTLS requires both a client certificate and private key")
        if (certificate or ca) and parsed_url.scheme != "https":
            raise ValueError("Schema Registry TLS configuration requires an https:// URL")
        if certificate or ca:
            context = ssl.create_default_context(cafile=ca or None)
            if certificate and key:
                context.load_cert_chain(
                    certfile=certificate, keyfile=key, password=key_password
                )
            self.verify: ssl.SSLContext | bool = context
        else:
            self.verify = True

    def _request(self, method: str, path: str, **kwargs: Any) -> dict[str, Any]:
        with httpx.Client(timeout=15.0, auth=self.auth, verify=self.verify) as client:
            response = client.request(method, self.url + path, **kwargs)
            response.raise_for_status()
            data = response.json()
        if not isinstance(data, dict):
            raise ValueError("Unexpected response from Schema Registry")
        return data

    def load(self, subject: str, version: str = "latest") -> LoadedSchema:
        endpoint = f"/subjects/{quote(subject, safe='')}/versions/{quote(version, safe='')}"
        data = self._request("GET", endpoint)
        if data.get("schemaType", "AVRO") != "AVRO":
            raise ValueError(f"Subject {subject!r} is not an Avro schema")
        if data.get("references"):
            raise ValueError(
                "Schema Registry references are not supported; use a standalone Avro schema"
            )
        if not isinstance(data.get("schema"), str) or not isinstance(data.get("id"), int):
            raise ValueError("Schema Registry response is missing 'schema' or numeric 'id'")
        return LoadedSchema(
            _parse_avro_json(data["schema"], f"registry subject {subject}"),
            data["id"],
            f"registry:{subject}@{version}",
        )

    def register(self, subject: str, schema: dict[str, Any]) -> int:
        """Register/reuse a schema version and return its global schema ID."""
        endpoint = f"/subjects/{quote(subject, safe='')}/versions"
        result = self._request("POST", endpoint, json={"schema": json.dumps(schema)})
        schema_id = result.get("id")
        if not isinstance(schema_id, int):
            raise ValueError("Schema Registry did not return a numeric schema ID")
        return schema_id
