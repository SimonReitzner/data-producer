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


def test_missing_schema_reports_a_cli_error(tmp_path):
    path = tmp_path / "missing.avsc"
    result = runner.invoke(app, ["--schema-file", str(path), "--output", "stdout"])
    assert result.exit_code == 1
    assert result.stdout == ""
    assert result.stderr.startswith("Error:")
    assert "missing.avsc" in result.stderr


def test_invalid_locale_reports_a_cli_error():
    result = runner.invoke(
        app,
        ["--schema-file", "examples/customer.avsc", "--output", "stdout", "--locale", "xx_YY"],
    )
    assert result.exit_code == 1
    assert "Unknown Faker locale" in result.stderr
