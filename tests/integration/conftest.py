"""Container fixtures for end-to-end tests."""

import time

import boto3
import httpx
import pytest
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError, EndpointConnectionError
from testcontainers.core.container import DockerContainer
from testcontainers.kafka import RedpandaContainer


@pytest.fixture(scope="module")
def redpanda():
    # Redpanda provides both Kafka and the Confluent-compatible Schema Registry API.
    with RedpandaContainer(
        image="docker.redpanda.com/redpandadata/redpanda:v24.3.4"
    ).with_exposed_ports(8081) as container:
        host = container.get_container_host_ip()
        url = f"http://{host}:{container.get_exposed_port(8081)}"
        deadline = time.monotonic() + 45
        while True:
            try:
                response = httpx.get(f"{url}/subjects", timeout=2)
                response.raise_for_status()
                break
            except (httpx.HTTPError, OSError):
                if time.monotonic() > deadline:
                    pytest.fail("Schema Registry in Redpanda did not become ready")
                time.sleep(0.5)
        yield {"bootstrap_servers": container.get_bootstrap_server(), "registry_url": url}


@pytest.fixture(scope="module")
def rustfs_storage():
    with (
        DockerContainer("rustfs/rustfs:1.0.6")
        .with_env("RUSTFS_ACCESS_KEY", "test-access")
        .with_env("RUSTFS_SECRET_KEY", "test-secret")
        .with_env("RUSTFS_ADDRESS", ":9000")
        .with_command("/data")
        .with_exposed_ports(9000)
    ) as container:
        endpoint = (
            f"http://{container.get_container_host_ip()}:{container.get_exposed_port(9000)}"
        )
        client = boto3.client(
            "s3",
            endpoint_url=endpoint,
            region_name="us-east-1",
            aws_access_key_id="test-access",
            aws_secret_access_key="test-secret",
            config=Config(s3={"addressing_style": "path"}),
        )
        deadline = time.monotonic() + 90
        while True:
            try:
                client.list_buckets()
                break
            except (BotoCoreError, ClientError, EndpointConnectionError):
                if time.monotonic() > deadline:
                    pytest.fail("RustFS did not become ready")
                time.sleep(0.5)
        yield {"client": client, "endpoint": endpoint}
