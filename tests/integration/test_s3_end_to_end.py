"""Load an Avro schema from a containerized S3-compatible service."""

import json
from pathlib import Path
from uuid import uuid4

import pytest
from typer.testing import CliRunner

from data_producer.cli import app
from data_producer.schema import load_s3

SCHEMA_PATH = Path(__file__).resolve().parents[2] / "examples" / "customer.avsc"


@pytest.mark.integration
def test_s3_schema_to_stdout(rustfs_storage, monkeypatch):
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
    uri = f"s3://{bucket}/{key}"
    assert load_s3(uri).schema["name"] == "Customer"
    result = CliRunner().invoke(
        app,
        ["--schema-s3", uri, "--output", "stdout", "--count", "4", "--seed", "11"],
    )
    assert result.exit_code == 0, result.output
    records = [json.loads(line) for line in result.stdout.splitlines()]
    assert len(records) == 4
    assert all("@" in record["email"] for record in records)
