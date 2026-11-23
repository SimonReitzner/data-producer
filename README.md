# data-producer

Generate **schema-valid fake Avro records** using Faker and publish them to a Kafka topic. The command-line interface is built with **Typer** and runs on **Python 3.12** with **uv**. Supports three schema sources: **local `.avsc`**, **Amazon S3**, or **Confluent-compatible Schema Registry**.

## Quick start

```bash
uv sync
# Start a local Kafka broker + Schema Registry (Docker needed):
docker compose up -d

uv run data-producer --topic customers \
  --bootstrap-servers localhost:19092 \
  --schema-file examples/customer.avsc \
  --count 100 --seed 42 --key-field customer_id
```

`uv` reads `.python-version` and installs Python 3.12 automatically if necessary (internet access required). The `data-producer` command is exposed through Typer using the `[project.scripts]` entry point in `pyproject.toml`. Run `uv run data-producer --help` for Typer's auto-generated option descriptions and validation. To stop the local broker, run `docker compose down`.

## Schema sources

Choose **exactly one** schema source.

### 1. Local `.avsc` JSON file

```bash
uv run data-producer --topic customers \
  --schema-file examples/customer.avsc \
  --bootstrap-servers localhost:19092 \
  --count 100
```

This sends **raw Avro binary** (no Confluent schema-ID header). Consumers must have the writer schema independently.

### 2. Avro schema from S3

```bash
AWS_PROFILE=dev uv run data-producer --topic customers \
  --schema-s3 s3://my-data-bucket/avro/customer.avsc \
  --bootstrap-servers localhost:19092 \
  --count 1000 --interval-ms 100
```

S3 authentication follows the default boto3/AWS credential chain (environment variables, profiles, instance/pod roles). IAM permission `s3:GetObject` is required. As with local files, the default payload is raw Avro.

### 3. Fetch schema directly from Schema Registry

```bash
export SCHEMA_REGISTRY_URL=http://localhost:18081
uv run data-producer --topic customers \
  --schema-registry-subject customers-value \
  --schema-version latest \
  --bootstrap-servers localhost:19092 \
  --count 100 --key-field customer_id
```

A schema must already exist under the subject. Schema Registry mode fetches the schema and its **global schema ID**, and sends Avro using the **Confluent wire format**: `0x00` + 4-byte big-endian schema ID + Avro binary payload. This works with consumers configured to fetch schemas from a compatible registry.

To register the example schema in the local registry first:

```bash
uv run data-producer --topic customers \
  --schema-file examples/customer.avsc \
  --register-subject customers-value \
  --schema-registry-url http://localhost:18081 \
  --bootstrap-servers localhost:19092 --count 10
```

`--register-subject` is **opt-in**, registers/reuses the local or S3 schema in Schema Registry, and sends Confluent-framed messages. Avoid it if registration is not allowed by the registry's compatibility settings or your permissions.

## Streaming & data generation

```bash
uv run data-producer --topic customers \
  --schema-file examples/customer.avsc \
  --bootstrap-servers localhost:19092 \
  --continuous --interval-ms 500 --locale de_CH \
  --null-probability 0.2
```

Use `Ctrl+C` to stop; buffered Kafka sends are flushed. `--count` defaults to 10, `--continuous` streams indefinitely, `--interval-ms` controls time between records, and `--seed` makes the fake data reproducible. Records include field-name-aware fake values (emails, names, IDs, addresses, and more). Supports Avro record, enum, array, map, union, fixed, bytes, and standard primitives, plus common Avro logical types including timestamps, dates, UUIDs and decimals. Nested and nullable recursive records are supported, up to a safety depth.

## Kafka / Schema Registry authentication

Configure with environment variables; avoid passing secrets on the command line:

| Variable | Purpose |
| --- | --- |
| `KAFKA_BOOTSTRAP_SERVERS` | Kafka brokers, defaults to `localhost:9092` |
| `KAFKA_SECURITY_PROTOCOL` | `PLAINTEXT`, `SSL`, `SASL_SSL`, etc. |
| `KAFKA_SASL_MECHANISM` | SASL mechanism (`PLAIN`, `SCRAM-SHA-512`, etc.) |
| `KAFKA_SASL_USERNAME`, `KAFKA_SASL_PASSWORD` | Kafka SASL credentials |
| `KAFKA_SSL_CA_LOCATION` | Path to Kafka TLS CA |
| `SCHEMA_REGISTRY_URL` | Registry URL |
| `SCHEMA_REGISTRY_USERNAME`, `SCHEMA_REGISTRY_PASSWORD` | Registry basic-auth credentials |
| `AWS_PROFILE` / AWS SDK variables | S3 credentials/profile |

For additional librdkafka options, specify `--kafka-config kafka-config.json`. It accepts a JSON object using exact librdkafka names, e.g. `{"acks": "all", "compression.type": "snappy"}`. Explicit config-file entries override defaults and environment-derived Kafka settings.

## Validation & tests

```bash
uv run ruff check .
uv run pytest -q
```

Tests cover fake-data validation, seed determinism, Avro serialization including the Confluent header, registry API behavior, S3 loading, and Kafka publishing with a mocked producer. CI runs these checks on Python 3.12.

## Layout

```text
src/data_producer/
  cli.py        Typer app, options, and validation
  generator.py  Schema-driven Faker generator
  kafka.py      Kafka config, serialization, publishing
  schema.py     Local/S3/Schema Registry loaders
examples/customer.avsc
compose.yaml    Local Kafka and Schema Registry
.github/workflows/ci.yml
```

## Current limitations

- Schema Registry **references** are not resolved. Use a standalone Avro schema (inline nested definitions work).
- The generator targets **Avro record** schemas, not top-level primitive or union schemas.
- File/S3 modes use raw binary Avro unless you explicitly register the schema; do not mix raw and Confluent-framed records in a topic whose consumers expect only one format.
- Kafka topics must exist already or the broker must allow auto-creation; this tool does not manage topics.
- The included Docker Compose setup is intended for local development, not production.
