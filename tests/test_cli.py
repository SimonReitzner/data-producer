from typer.testing import CliRunner

from data_producer.cli import app

runner = CliRunner()


def test_help():
    result = runner.invoke(app, ["--help"])
    assert result.exit_code == 0
    assert "--schema-file" in result.output
    assert "--schema-s3" in result.output
    assert "Subject to fetch" in result.output
    assert "--output" in result.output


def test_exactly_one_schema_source():
    result = runner.invoke(app, ["--topic", "customers"])
    assert result.exit_code != 0
    assert "exactly one" in result.output


def test_registry_requires_url():
    result = runner.invoke(
        app, ["--topic", "customers", "--schema-registry-subject", "customers-value"]
    )
    assert result.exit_code != 0
    assert "SCHEMA_REGISTRY_URL" in result.output
