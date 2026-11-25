import json
from io import BytesIO
from pathlib import Path
from types import SimpleNamespace

import pytest

from data_producer.schema import Registry, load_file, load_s3


def test_load_file(tmp_path: Path):
    path = tmp_path / "example.avsc"
    path.write_text('{"type":"record","name":"T","fields":[]}')
    source = load_file(path)
    assert source.schema_id is None
    assert source.schema["name"] == "T"


def test_load_s3(monkeypatch):
    called = {}

    def get_object(**kwargs):
        called.update(kwargs)
        return {"Body": BytesIO(b'{"type":"record","name":"T","fields":[]}')}

    monkeypatch.setattr(
        "data_producer.schema.boto3.client",
        lambda *args, **kwargs: SimpleNamespace(get_object=get_object),
    )
    source = load_s3("s3://my-bucket/avro/test.avsc")
    assert called == {"Bucket": "my-bucket", "Key": "avro/test.avsc"}
    assert source.schema["name"] == "T"


def test_registry_fetch(monkeypatch):
    captured = {}

    class FakeClient:
        def __init__(self, **kwargs):
            captured["auth"] = kwargs["auth"]

        def __enter__(self):
            return self

        def __exit__(self, *_):
            pass

        def request(self, method, url, **kwargs):
            captured.update(method=method, url=url)
            return SimpleNamespace(
                raise_for_status=lambda: None,
                json=lambda: {
                    "id": 27,
                    "schema": json.dumps({"type": "record", "name": "T", "fields": []}),
                },
            )

    monkeypatch.setattr("data_producer.schema.httpx.Client", FakeClient)
    schema = Registry("https://registry.example.com/", "user", "password").load("topic-value")
    assert schema.schema_id == 27
    assert captured == {
        "auth": ("user", "password"),
        "method": "GET",
        "url": "https://registry.example.com/subjects/topic-value/versions/latest",
    }


def test_registry_rejects_references(monkeypatch):
    class FakeClient:
        def __init__(self, **kwargs):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *_):
            pass

        def request(self, *_args, **_kwargs):
            return SimpleNamespace(
                raise_for_status=lambda: None,
                json=lambda: {"id": 1, "schema": "{}", "references": [{"name": "x"}]},
            )

    monkeypatch.setattr("data_producer.schema.httpx.Client", FakeClient)
    with pytest.raises(ValueError, match="references are not supported"):
        Registry("https://registry.example.com").load("topic-value")


def test_bad_s3_uri():
    with pytest.raises(ValueError, match="s3://"):
        load_s3("https://bucket/key")


def test_s3_custom_endpoint(monkeypatch):
    calls = []

    def client(*args, **kwargs):
        calls.append((args, kwargs))
        return SimpleNamespace(get_object=lambda **_: {"Body": BytesIO(b'{}')})

    monkeypatch.setattr("data_producer.schema.boto3.client", client)
    monkeypatch.setenv("S3_ENDPOINT_URL", "http://localhost:9000")
    load_s3("s3://example/test.avsc")
    assert calls == [(("s3",), {"endpoint_url": "http://localhost:9000"})]


def test_s3_uri_decodes_key(monkeypatch):
    called = {}

    def get_object(**kwargs):
        called.update(kwargs)
        return {"Body": BytesIO(b'{"type":"record","name":"T","fields":[]}')}

    monkeypatch.setattr(
        "data_producer.schema.boto3.client",
        lambda *args, **kwargs: SimpleNamespace(get_object=get_object),
    )
    load_s3("s3://my-bucket/schemas/customer%20record.avsc")
    assert called == {"Bucket": "my-bucket", "Key": "schemas/customer record.avsc"}
