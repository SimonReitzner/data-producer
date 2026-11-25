# data-producer

Generate **schema-valid fake Avro records** using Faker and publish them to a Kafka topic or print them as JSON Lines to standard output. The command-line interface is built with **Typer** and runs on **Python 3.12** with **uv**. Configuration can be loaded from **`.env`** with `python-dotenv`. Supports three schema sources: **local `.avsc`**, **Amazon S3**, or **Confluent-compatible Schema Registry**.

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

## Docker

The **Dockerfile** builds a Python 3.12 image using `uv`. It installs the runtime dependencies, includes the example Avro schema, and runs the Typer CLI as an unprivileged user. The default command generates 10 JSON Lines records without contacting Kafka.

```bash
docker build -t data-producer:local .
docker run --rm data-producer:local
```

Run the producer against a local Kafka broker and Schema Registry using Docker Compose:

```bash
docker compose --profile producer run --rm --build producer
```

This starts Redpanda if needed, waits for broker health, registers `customers-value`, and publishes 100 Avro records to the `customers` topic. The producer uses `redpanda:9092` and `http://redpanda:8081` inside Docker. From the host, use `localhost:19092` and `http://localhost:18081` instead.

Start RustFS, the optional S3-compatible service, separately:

```bash
docker compose --profile s3 up -d rustfs
```

The RustFS API is available at `http://localhost:9000`. The local-only default credentials are `local-rustfs-access` / `local-rustfs-secret` and can be overridden through `RUSTFS_ACCESS_KEY` and `RUSTFS_SECRET_KEY`. Set `S3_ENDPOINT_URL` to the endpoint reachable **from the producer's network** (`http://rustfs:9000` from Compose, `http://localhost:9000` from the host); upload the `.avsc` object before using `--schema-s3`. Do not use the example credentials for externally accessible storage.

For remote Kafka, Schema Registry, or S3, inject credentials at runtime rather than building them into the image. For example, pass `--env-file .env` to `docker run` and mount the TLS client certificates read-only. Certificate paths configured by environment variables must point to the **paths inside the container**. `.dockerignore` excludes dotenv files, keys, certificates, and test reports from the image build context.

The Dockerfile builds the **producer image**. Compose starts the **Redpanda**, **RustFS**, and **producer** containers; integration tests still create isolated infrastructure with Testcontainers. No Kafka or S3 service is bundled into the producer image. The `docker` GitHub Actions job validates Compose, builds the image, and runs a stdout smoke test.

## Print locally without Kafka

```bash
uv run data-producer --output stdout \
  --schema-file examples/customer.avsc --count 5 --seed 42
```

Stdout mode does not need `--topic`, a Kafka broker, or a Kafka client certificate. It prints **one JSON object per line**, so you can redirect or pipe the records:

```bash
uv run data-producer --output stdout \
  --schema-file examples/customer.avsc --count 100 > customers.jsonl
```

JSON Lines is readable output, not Avro wire encoding. Dates and timestamps are ISO-8601 strings, decimals are strings, and binary fields are Base64 strings. Use `--continuous --interval-ms 250` for continuous local output. A Schema Registry source still requires network access to the registry, even in stdout mode.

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

S3 authentication follows the default boto3/AWS credential chain (environment variables, profiles, instance/pod roles). IAM permission `s3:GetObject` is required. As with local files, the default payload is raw Avro. For local S3-compatible services such as RustFS, set `S3_ENDPOINT_URL=http://localhost:9000`.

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

## S3 access keys and dotenv

Copy `.env.example` to `.env` and replace the example credentials with real values. `.env` is gitignored. The CLI loads `.env` from your current working directory before Typer evaluates environment-backed options, using `python-dotenv`. Exported shell variables override values in `.env`. For a different file, set `DATA_PRODUCER_ENV_FILE=/path/to/config.env` before launching the CLI.

```dotenv
AWS_ACCESS_KEY_ID=your-aws-access-key-id
AWS_SECRET_ACCESS_KEY=your-aws-secret-access-key
AWS_DEFAULT_REGION=eu-central-1
# AWS_SESSION_TOKEN=your-session-token  # when using temporary credentials
```

`boto3` reads these exact standard AWS variables automatically when loading an `s3://` schema. For production, prefer IAM roles or profiles over long-lived static keys. You do not need a separate S3 auth implementation.

## Kafka and Schema Registry mutual TLS (mTLS)

Kafka and Schema Registry use **independent client certificates**. A client certificate (`.crt` or `.pem`) and private key (`.key`) are both required for mTLS. If using a private certificate authority, also configure a CA certificate to verify the server. Do not commit private keys or working `.env` files.

```dotenv
# Kafka producer client identity (librdkafka)
KAFKA_BOOTSTRAP_SERVERS=kafka.example.com:9093
KAFKA_SECURITY_PROTOCOL=SSL
KAFKA_SSL_CERTIFICATE_LOCATION=/etc/data-producer/kafka-client.crt
KAFKA_SSL_KEY_LOCATION=/etc/data-producer/kafka-client.key
KAFKA_SSL_CA_LOCATION=/etc/data-producer/kafka-ca.crt
# KAFKA_SSL_KEY_PASSWORD=optional-password

# Schema Registry HTTPS client identity (HTTPX)
SCHEMA_REGISTRY_URL=https://schema-registry.example.com
SCHEMA_REGISTRY_SSL_CERTIFICATE_LOCATION=/etc/data-producer/registry-client.crt
SCHEMA_REGISTRY_SSL_KEY_LOCATION=/etc/data-producer/registry-client.key
SCHEMA_REGISTRY_SSL_CA_LOCATION=/etc/data-producer/registry-ca.crt
# SCHEMA_REGISTRY_SSL_KEY_PASSWORD=optional-password
```

Kafka automatically selects `SSL` when both client certificate paths are set, unless you explicitly specify `SASL_SSL`. A non-TLS protocol is rejected if Kafka client certificates are configured. Schema Registry uses a verified `ssl.SSLContext` and HTTPS for mTLS. Registry Basic Auth also requires HTTPS. The two CA certificates may differ. Both CA paths are optional if the servers are signed by a trusted public CA.

The optional CA certificates **verify the server**; the client certificate and private key **identify the producer to the server**. The brokers and registry must be configured to request/trust those client identities; client-side settings alone cannot enable mTLS on a server.

## Additional environment variables

Configure with environment variables; avoid passing secrets on the command line:

| Variable | Purpose |
| --- | --- |
| `KAFKA_BOOTSTRAP_SERVERS` | Kafka brokers, defaults to `localhost:9092` |
| `KAFKA_SECURITY_PROTOCOL` | `PLAINTEXT`, `SSL`, `SASL_SSL`, etc. |
| `KAFKA_SASL_MECHANISM` | SASL mechanism (`PLAIN`, `SCRAM-SHA-512`, etc.) |
| `KAFKA_SASL_USERNAME`, `KAFKA_SASL_PASSWORD` | Kafka SASL credentials |
| `KAFKA_SSL_CA_LOCATION` | Path to Kafka TLS CA |
| `KAFKA_SSL_CERTIFICATE_LOCATION`, `KAFKA_SSL_KEY_LOCATION` | Kafka mTLS certificate and private key |
| `KAFKA_SSL_KEY_PASSWORD` | Optional encrypted Kafka private-key password |
| `SCHEMA_REGISTRY_URL` | Registry URL |
| `SCHEMA_REGISTRY_USERNAME`, `SCHEMA_REGISTRY_PASSWORD` | Optional Registry Basic Auth credentials (requires HTTPS) |
| `SCHEMA_REGISTRY_SSL_CERTIFICATE_LOCATION`, `SCHEMA_REGISTRY_SSL_KEY_LOCATION` | Registry mTLS certificate and private key |
| `SCHEMA_REGISTRY_SSL_CA_LOCATION` | Registry TLS CA certificate |
| `SCHEMA_REGISTRY_SSL_KEY_PASSWORD` | Optional encrypted Registry private-key password |
| `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN` | S3 credentials via the AWS SDK |
| `AWS_DEFAULT_REGION` | AWS region |
| `S3_ENDPOINT_URL` | Optional S3-compatible endpoint override (e.g. RustFS) |
| `DATA_PRODUCER_ENV_FILE` | Optional path to an alternative dotenv file |
| `AWS_PROFILE` / AWS SDK variables | S3 credentials/profile |

For additional librdkafka options, specify `--kafka-config kafka-config.json`. It accepts a JSON object using exact librdkafka names, e.g. `{"acks": "all", "compression.type": "snappy"}`. Explicit config-file entries override defaults and environment-derived Kafka settings.

## Testing

Unit tests run without Docker, Kafka, S3, or Schema Registry services:

```bash
uv sync --group dev
uv run ruff check .
uv run pytest tests/unit -q
```

Integration tests use the Python **testcontainers** package to start isolated service containers, plus a local HTTPS server for a real Schema Registry mTLS handshake. They require a running Docker Engine and permission to pull container images:

```bash
uv sync --group dev --group integration
uv run pytest tests/integration -q -m integration
```

The integration suite covers:

- **Redpanda (Kafka + Schema Registry):** local Avro to Kafka, Registry schema ID and Confluent framing, Registry-sourced stdout.
- **RustFS (S3-compatible):** load an `.avsc` file through boto3, S3 schema to Kafka and stdout.
- **mTLS:** client certificate authentication against a locally secured HTTPS Schema Registry endpoint, with a generated CA and client certificate.

Kafka producer and SSL configuration are also checked by unit tests without requiring a broker. Each push runs separate `unit` and `integration` jobs in GitHub Actions. Integration tests require Docker; they are not silently skipped when Docker is unavailable.

### Code coverage

Coverage is collected with `pytest-cov`, including branch coverage. Run the unit suite without Docker:

```bash
uv run pytest tests/unit -q \
  --cov=data_producer --cov-branch \
  --cov-report=term-missing \
  --cov-report=html:htmlcov \
  --cov-report=xml:coverage.xml
```

Run unit and integration tests together to calculate overall coverage (Docker required):

```bash
uv sync --group dev --group integration
uv run pytest tests/unit tests/integration -q \
  --cov=data_producer --cov-branch \
  --cov-report=term-missing \
  --cov-report=html:htmlcov \
  --cov-report=xml:coverage.xml
```

The HTML report is at `htmlcov/index.html`; `coverage.xml` can be imported by code-quality tools. GitHub Actions uploads `unit-coverage` (XML from unit tests) and `full-coverage` (combined XML and HTML from both suites) as artifacts. Reports are generated on CI runners and excluded from Git.


## Layout

```text
src/data_producer/
  cli.py        Typer app, options, and validation
  generator.py  Schema-driven Faker generator
  kafka.py      Kafka config, serialization, publishing
  output.py     JSON Lines stdout output
  config.py     dotenv initialization
  schema.py     Local/S3/Schema Registry loaders
examples/customer.avsc
Dockerfile      Container image for the producer
.dockerignore   Build-context exclusions
compose.yaml    Local Redpanda, RustFS, and producer services
.github/workflows/ci.yml
```

## Current limitations

- Schema Registry **references** are not resolved. Use a standalone Avro schema (inline nested definitions work).
- The generator targets **Avro record** schemas, not top-level primitive or union schemas.
- File/S3 modes use raw binary Avro unless you explicitly register the schema; do not mix raw and Confluent-framed records in a topic whose consumers expect only one format.
- Kafka topics must exist already or the broker must allow auto-creation; this tool does not manage topics.
- The included Docker Compose setup is intended for local development, not production. Its Redpanda and RustFS services do not enforce mTLS by default.