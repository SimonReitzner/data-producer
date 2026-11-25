"""Command line interface for data-producer."""

import os
from enum import Enum
from pathlib import Path
from typing import Annotated

import httpx
import typer
from botocore.exceptions import BotoCoreError, ClientError
from confluent_kafka import KafkaException
from fastavro import parse_schema
from fastavro.schema import SchemaParseException

from data_producer.config import load_environment
from data_producer.generator import AvroFaker
from data_producer.kafka import KafkaDeliveryError, publish
from data_producer.output import print_records
from data_producer.schema import LoadedSchema, Registry, load_file, load_s3

# Load before Typer/Click resolves option environment-variable defaults.
load_environment()

app = typer.Typer(no_args_is_help=True, add_completion=False, help=__doc__)


class OutputMode(str, Enum):
    kafka = "kafka"
    stdout = "stdout"


def _load_schema(
    *,
    schema_file: Path | None,
    schema_s3: str | None,
    schema_registry_subject: str | None,
    schema_registry_url: str | None,
    schema_version: str,
    register_subject: str | None,
) -> LoadedSchema:
    registry = None
    if schema_registry_subject is not None or register_subject:
        url = schema_registry_url or os.getenv("SCHEMA_REGISTRY_URL")
        if not url:
            raise typer.BadParameter("--schema-registry-url or SCHEMA_REGISTRY_URL is required")
        registry = Registry(
            url,
            os.getenv("SCHEMA_REGISTRY_USERNAME"),
            os.getenv("SCHEMA_REGISTRY_PASSWORD"),
        )

    if schema_file is not None:
        source = load_file(schema_file)
    elif schema_s3 is not None:
        source = load_s3(schema_s3)
    else:
        assert registry is not None and schema_registry_subject is not None
        source = registry.load(schema_registry_subject, schema_version)

    parse_schema(source.schema)
    if register_subject:
        assert registry is not None
        source = LoadedSchema(
            source.schema, registry.register(register_subject, source.schema), source.origin
        )
    return source


@app.command()
def produce(
    topic: Annotated[
        str | None, typer.Option(envvar="KAFKA_TOPIC", help="Destination Kafka topic (Kafka mode).")
    ] = None,
    schema_file: Annotated[Path | None, typer.Option(help="Local .avsc JSON file.")] = None,
    schema_s3: Annotated[str | None, typer.Option(help="s3://bucket/key.avsc URI.")] = None,
    schema_registry_subject: Annotated[
        str | None, typer.Option(help="Subject to fetch directly from Schema Registry.")
    ] = None,
    schema_registry_url: Annotated[
        str | None, typer.Option(help="Confluent-compatible Schema Registry base URL.")
    ] = None,
    schema_version: Annotated[
        str, typer.Option(help="Registry version (number or latest).")
    ] = "latest",
    register_subject: Annotated[
        str | None, typer.Option(help="Register a local/S3 schema under this registry subject.")
    ] = None,
    bootstrap_servers: Annotated[
        str | None, typer.Option(help="Kafka broker addresses, comma-separated.")
    ] = None,
    output: Annotated[
        OutputMode, typer.Option(help="Output destination: kafka or stdout (JSON Lines).")
    ] = OutputMode.kafka,
    count: Annotated[int, typer.Option(min=1, help="Number of records to generate.")] = 10,
    continuous: Annotated[
        bool, typer.Option(help="Stream until interrupted; ignores --count.")
    ] = False,
    interval_ms: Annotated[
        int, typer.Option(min=0, help="Delay between records (milliseconds).")
    ] = 0,
    key_field: Annotated[
        str | None, typer.Option(help="Top-level Avro field to use as Kafka key.")
    ] = None,
    locale: Annotated[str, typer.Option(help="Faker locale, e.g. en_US or de_CH.")] = "en_US",
    seed: Annotated[int | None, typer.Option(help="Seed for reproducible fake values.")] = None,
    null_probability: Annotated[
        float, typer.Option(min=0, max=1, help="Chance of null for nullable unions.")
    ] = 0.1,
    kafka_config: Annotated[
        Path | None, typer.Option(help="JSON file with additional librdkafka settings.")
    ] = None,
) -> None:
    """Generate fake Avro records and send them to Kafka or standard output."""
    selected = sum(x is not None for x in (schema_file, schema_s3, schema_registry_subject))
    if selected != 1:
        raise typer.BadParameter(
            "Specify exactly one of --schema-file, --schema-s3, --schema-registry-subject"
        )
    if output == OutputMode.kafka and not topic:
        raise typer.BadParameter("--topic or KAFKA_TOPIC is required for Kafka output")
    if output == OutputMode.stdout and (key_field is not None or kafka_config is not None):
        raise typer.BadParameter("--key-field and --kafka-config are only used for Kafka output")
    if register_subject and schema_registry_subject:
        raise typer.BadParameter("--register-subject only works with --schema-file or --schema-s3")

    try:
        source = _load_schema(
            schema_file=schema_file,
            schema_s3=schema_s3,
            schema_registry_subject=schema_registry_subject,
            schema_registry_url=schema_registry_url,
            schema_version=schema_version,
            register_subject=register_subject,
        )
        generator = AvroFaker(
            source.schema, locale=locale, seed=seed, null_probability=null_probability
        )
        if output == OutputMode.stdout:
            print_records(
                generator,
                count=count,
                continuous=continuous,
                interval_ms=interval_ms,
            )
        else:
            target = bootstrap_servers or os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
            encoding = (
                f"Confluent ID {source.schema_id}" if source.schema_id is not None else "raw Avro"
            )
            typer.echo(
                f"Publishing to {topic!r} with schema from {source.origin} ({encoding})",
                err=True,
            )
            sent = publish(
                source=source,
                generator=generator,
                topic=topic,
                bootstrap_servers=target,
                count=count,
                continuous=continuous,
                interval_ms=interval_ms,
                key_field=key_field,
                kafka_config_file=str(kafka_config) if kafka_config else None,
            )
            typer.echo(f"Published {sent} Kafka messages", err=True)
    except KeyboardInterrupt:
        typer.echo("Interrupted", err=True)
        raise typer.Exit(code=130) from None
    except (
        BotoCoreError,
        ClientError,
        httpx.HTTPError,
        httpx.InvalidURL,
        KafkaDeliveryError,
        KafkaException,
        OSError,
        SchemaParseException,
        ValueError,
    ) as exc:
        typer.echo(f"Error: {exc}", err=True)
        raise typer.Exit(code=1) from None


if __name__ == "__main__":
    app()
