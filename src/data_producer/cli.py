"""Command line interface for data-producer."""

import os
from pathlib import Path
from typing import Annotated

import typer
from fastavro import parse_schema

from data_producer.generator import AvroFaker
from data_producer.kafka import publish
from data_producer.schema import Registry, load_file, load_s3

app = typer.Typer(no_args_is_help=True, add_completion=False, help=__doc__)


@app.command()
def produce(
    topic: Annotated[str, typer.Option(envvar="KAFKA_TOPIC", help="Destination Kafka topic.")],
    schema_file: Annotated[Path | None, typer.Option(help="Local .avsc JSON file.")] = None,
    schema_s3: Annotated[str | None, typer.Option(help="s3://bucket/key.avsc URI.")] = None,
    schema_registry_subject: Annotated[
        str | None, typer.Option(help="Subject to fetch directly from Schema Registry.")
    ] = None,
    schema_registry_url: Annotated[
        str | None, typer.Option(help="Confluent-compatible Schema Registry base URL.")
    ] = None,
    schema_version: Annotated[str, typer.Option(help="Registry version (number or latest).")]
    = "latest",
    register_subject: Annotated[
        str | None, typer.Option(help="Register a local/S3 schema under this registry subject.")
    ] = None,
    bootstrap_servers: Annotated[
        str | None, typer.Option(help="Kafka broker addresses, comma-separated.")
    ] = None,
    count: Annotated[int, typer.Option(min=1, help="Number of records to send.")] = 10,
    continuous: Annotated[bool, typer.Option(help="Stream until interrupted; ignores --count.")]
    = False,
    interval_ms: Annotated[int, typer.Option(min=0, help="Delay between records (milliseconds).")]
    = 0,
    key_field: Annotated[str | None, typer.Option(help="Top-level Avro field to use as Kafka key.")]
    = None,
    locale: Annotated[str, typer.Option(help="Faker locale, e.g. en_US or de_CH.")] = "en_US",
    seed: Annotated[int | None, typer.Option(help="Seed for reproducible fake values.")] = None,
    null_probability: Annotated[
        float, typer.Option(min=0, max=1, help="Chance of null for nullable unions.")
    ] = 0.1,
    kafka_config: Annotated[
        Path | None, typer.Option(help="JSON file with additional librdkafka settings.")
    ] = None,
) -> None:
    """Generate fake Avro messages and publish them to Kafka."""
    selected = sum(x is not None for x in (schema_file, schema_s3, schema_registry_subject))
    if selected != 1:
        raise typer.BadParameter(
            "Specify exactly one of --schema-file, --schema-s3, --schema-registry-subject"
        )
    if register_subject and schema_registry_subject:
        raise typer.BadParameter("--register-subject only works with --schema-file or --schema-s3")
    url = schema_registry_url or os.getenv("SCHEMA_REGISTRY_URL")
    registry = Registry(
        url,
        os.getenv("SCHEMA_REGISTRY_USERNAME"),
        os.getenv("SCHEMA_REGISTRY_PASSWORD"),
    ) if (schema_registry_subject or register_subject) and url else None
    if (schema_registry_subject or register_subject) and registry is None:
        raise typer.BadParameter("--schema-registry-url or SCHEMA_REGISTRY_URL is required")

    if schema_file is not None:
        source = load_file(schema_file)
    elif schema_s3 is not None:
        source = load_s3(schema_s3)
    else:
        assert registry is not None and schema_registry_subject is not None
        source = registry.load(schema_registry_subject, schema_version)

    # Fail before publishing if the schema is structurally invalid.
    parse_schema(source.schema)
    if register_subject:
        assert registry is not None
        from data_producer.schema import LoadedSchema

        registered_id = registry.register(register_subject, source.schema)
        source = LoadedSchema(source.schema, registered_id, source.origin)

    generator = AvroFaker(
        source.schema, locale=locale, seed=seed, null_probability=null_probability
    )
    target = bootstrap_servers or os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    encoding = (
        f"Confluent ID {source.schema_id}" if source.schema_id is not None else "raw Avro"
    )
    typer.echo(f"Publishing to {topic!r} with schema from {source.origin} ({encoding})")
    try:
        sent = publish(
            source=source,
            generator=generator,
            topic=topic,
            bootstrap_servers=target,
            count=count,
            continuous=continuous,
            interval_ms=interval_ms,
            key_field=key_field,
            kafka_config_file=str(kafka_config) if kafka_config is not None else None,
        )
    except KeyboardInterrupt:
        typer.echo("Interrupted; queued Kafka records have been flushed.")
        raise typer.Exit(code=130) from None
    typer.echo(f"Published {sent} Kafka messages")


if __name__ == "__main__":
    app()
