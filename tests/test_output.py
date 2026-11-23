"""Tests for output generation without a running Kafka broker."""

import base64
import json
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path

from typer.testing import CliRunner

from data_producer.cli import app
from data_producer.output import print_records

runner = CliRunner()
EXAMPLE = Path(__file__).parents[1] / "examples" / "customer.avsc"


def test_stdout_cli_generates_json_lines_without_kafka(monkeypatch):
    def fail_if_kafka_used(**_kwargs):
        raise AssertionError("Kafka publisher should not be called in stdout mode")

    monkeypatch.setattr("data_producer.cli.publish", fail_if_kafka_used)
    monkeypatch.delenv("KAFKA_TOPIC", raising=False)
    result = runner.invoke(
        app,
        ["--schema-file", str(EXAMPLE), "--output", "stdout", "--count", "3", "--seed", "42"],
    )
    assert result.exit_code == 0, result.output
    lines = result.stdout.splitlines()
    assert len(lines) == 3
    for line in lines:
        obj = json.loads(line)
        assert "@" in obj["email"]
        assert obj["customer_id"]
        assert isinstance(obj["created_at"], str)


def test_stdout_print_records_serializes_common_logical_types(capsys):
    class Dummy:
        def record(self):
            return {
                "when": datetime(2026, 1, 1, tzinfo=UTC),
                "day": date(2026, 1, 1),
                "price": Decimal("12.30"),
                "blob": b"\x00\xff",
            }

    assert print_records(Dummy(), count=1) == 1
    line = json.loads(capsys.readouterr().out)
    assert line == {
        "when": "2026-01-01T00:00:00+00:00",
        "day": "2026-01-01",
        "price": "12.30",
        "blob": base64.b64encode(b"\x00\xff").decode("ascii"),
    }


def test_kafka_mode_still_requires_topic():
    result = runner.invoke(app, ["--schema-file", str(EXAMPLE)])
    assert result.exit_code != 0
    assert "--topic" in result.output


def test_stdout_rejects_kafka_specific_options():
    result = runner.invoke(
        app, ["--schema-file", str(EXAMPLE), "--output", "stdout", "--key-field", "id"]
    )
    assert result.exit_code != 0
    assert "only used for Kafka" in result.output
