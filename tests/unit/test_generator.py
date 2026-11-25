import json
from decimal import Decimal
from pathlib import Path

import pytest
from fastavro import parse_schema, validate

from data_producer.generator import AvroFaker


EXAMPLE = Path(__file__).parents[2] / "examples" / "customer.avsc"


def test_sample_schema_generates_valid_records():
    schema = json.loads(EXAMPLE.read_text())
    faker = AvroFaker(schema, seed=42)
    parsed = parse_schema(schema)
    for _ in range(50):
        record = faker.record()
        assert validate(record, parsed, raise_errors=True)
        assert "@" in record["email"]
        assert 18 <= record["age"] <= 90


def test_seed_reproducibility():
    schema = json.loads(EXAMPLE.read_text())
    left = AvroFaker(schema, seed=123)
    right = AvroFaker(schema, seed=123)
    assert [left.record() for _ in range(5)] == [right.record() for _ in range(5)]


def test_nullable_and_composite_types():
    schema = {
        "type": "record", "name": "Test", "namespace": "demo",
        "fields": [
            {"name": "maybe", "type": ["null", "string"]},
            {"name": "choices", "type": {"type": "enum", "name": "Choice", "symbols": ["A", "B"]}},
            {"name": "nested", "type": {"type": "record", "name": "Nested", "fields": [
                {"name": "value", "type": "int"}
            ]}},
            {"name": "nested_again", "type": "Nested"},
            {"name": "metadata", "type": {"type": "map", "values": "string"}},
            {"name": "binary", "type": {"type": "fixed", "name": "Binary", "size": 8}},
            {
                "name": "amount",
                "type": {"type": "bytes", "logicalType": "decimal", "precision": 8, "scale": 2},
            },
        ],
    }
    faker = AvroFaker(schema, seed=1, null_probability=1)
    for _ in range(10):
        record = faker.record()
        assert record["maybe"] is None
        assert isinstance(record["amount"], Decimal)
        assert len(record["binary"]) == 8
        assert validate(record, parse_schema(schema), raise_errors=True)


def test_recursive_nullable_record_terminates():
    schema = {"type": "record", "name": "Node", "fields": [
        {"name": "label", "type": "string"},
        {"name": "next", "type": ["null", "Node"]},
    ]}
    item = AvroFaker(schema, seed=10, max_depth=5, null_probability=0).record()
    assert validate(item, parse_schema(schema), raise_errors=True)


def test_recursive_union_can_terminate_with_a_string():
    schema = {"type": "record", "name": "Node", "namespace": "demo", "fields": [
        {"name": "next", "type": ["string", "Node"]},
    ]}
    item = AvroFaker(schema, seed=0, max_depth=2).record()
    assert isinstance(item["next"], dict)
    assert validate(item, parse_schema(schema), raise_errors=True)


def test_union_retries_when_recursive_branch_cannot_terminate():
    link = {"type": "record", "name": "Link", "fields": [
        {"name": "node", "type": "Node"},
    ]}
    child = {"type": "record", "name": "Child", "fields": [
        {"name": "link", "type": link},
    ]}
    schema = {"type": "record", "name": "Node", "fields": [
        {"name": "next", "type": ["string", child]},
    ]}
    item = AvroFaker(schema, seed=0, max_depth=2).record()
    assert isinstance(item["next"], str)
    assert validate(item, parse_schema(schema), raise_errors=True)


def test_invalid_locale_has_a_clear_error():
    with pytest.raises(ValueError, match="Unknown Faker locale"):
        AvroFaker({"type": "record", "name": "R", "fields": []}, locale="xx_YY")
