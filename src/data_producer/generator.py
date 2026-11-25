"""Generate realistic data that follows an Avro schema."""

import random
from collections.abc import Iterator
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal
from typing import Any

from faker import Faker

NAMED_TYPES = {"record", "enum", "fixed"}


def records(generator: "AvroFaker", count: int, continuous: bool) -> Iterator[dict[str, Any]]:
    index = 0
    while continuous or index < count:
        yield generator.record()
        index += 1


class _DepthLimitError(ValueError):
    """This branch cannot generate a record within the depth limit."""


class AvroFaker:
    def __init__(
        self, schema: dict[str, Any], locale: str = "en_US", seed: int | None = None,
        null_probability: float = 0.1, max_depth: int = 5,
    ) -> None:
        if not 0 <= null_probability <= 1:
            raise ValueError("null_probability must be between 0 and 1")
        self.schema = schema
        try:
            self.faker = Faker(locale)
        except (AttributeError, ValueError) as exc:
            raise ValueError(f"Unknown Faker locale: {locale}") from exc
        self.random = random.Random(seed)
        if seed is not None:
            self.faker.seed_instance(seed)
        self.null_probability = null_probability
        self.max_depth = max_depth
        self.base_time = datetime.now(UTC) if seed is None else datetime(2026, 1, 1, tzinfo=UTC)
        self.named: dict[str, dict[str, Any]] = {}
        self._collect_named(schema, "")

    def _collect_named(self, schema: Any, namespace: str) -> None:
        if isinstance(schema, list):
            for branch in schema:
                self._collect_named(branch, namespace)
        elif isinstance(schema, dict):
            kind = schema.get("type")
            if isinstance(kind, (dict, list)):
                self._collect_named(kind, namespace)
            if isinstance(kind, str) and kind in NAMED_TYPES:
                name = schema["name"]
                effective_namespace = schema.get("namespace", namespace)
                full_name = (
                    name if "." in name else
                    f"{effective_namespace}.{name}" if effective_namespace else name
                )
                self.named[full_name] = schema
                namespace = full_name.rpartition(".")[0]
            if kind == "record":
                for field in schema.get("fields", []):
                    self._collect_named(field["type"], namespace)
            elif kind == "array":
                self._collect_named(schema["items"], namespace)
            elif kind == "map":
                self._collect_named(schema["values"], namespace)

    def record(self) -> dict[str, Any]:
        result = self._value(self.schema, "", "", 0)
        if not isinstance(result, dict):
            raise ValueError("The root Avro schema must be a record")
        return result

    def _resolve(self, name: str, namespace: str) -> tuple[dict[str, Any], str]:
        full_name = f"{namespace}.{name}" if namespace and "." not in name else name
        resolved = self.named.get(full_name) or self.named.get(name)
        if resolved is None:
            raise ValueError(f"Unrecognized Avro named type: {name}")
        return resolved, full_name

    def _value(self, schema: Any, field: str, namespace: str, depth: int) -> Any:
        if isinstance(schema, list):
            nullable = any(
                option == "null" or isinstance(option, dict) and option.get("type") == "null"
                for option in schema
            )
            if nullable and (
                depth >= self.max_depth or self.random.random() < self.null_probability
            ):
                return None
            choices = [
                s for s in schema
                if s != "null" and not (isinstance(s, dict) and s.get("type") == "null")
            ]
            if not choices:
                return None
            while choices:
                branch = self.random.choice(choices)
                try:
                    return self._value(branch, field, namespace, depth)
                except _DepthLimitError:
                    choices.remove(branch)
            raise _DepthLimitError("Recursive Avro union cannot terminate at max_depth")

        logical_type = schema.get("logicalType") if isinstance(schema, dict) else None
        if logical_type:
            logical = self._logical_value(logical_type, schema)
            if logical is not None:
                return logical
        kind = schema.get("type") if isinstance(schema, dict) else schema
        if isinstance(kind, (list, dict)):
            return self._value(kind, field, namespace, depth)
        if kind == "null":
            return None
        if kind == "boolean":
            return bool(self.random.getrandbits(1))
        if kind in ("int", "long"):
            if field.lower() in ("age", "customer_age"):
                return self.random.randint(18, 90)
            if field.lower() in ("quantity", "count", "stock"):
                return self.random.randint(0, 100)
            if field.lower() in ("year",):
                return self.random.randint(2000, 2026)
            return self.random.randint(0, 100_000)
        if kind in ("float", "double"):
            return round(self.random.uniform(0, 1000), 2)
        if kind == "bytes":
            return self.faker.word().encode("utf-8")
        if kind == "string":
            return self._string(field)
        if kind == "enum":
            return self.random.choice(schema["symbols"])
        if kind == "fixed":
            return self.random.randbytes(schema["size"])
        if kind == "array":
            if depth >= self.max_depth:
                return []
            return [
                self._value(schema["items"], field, namespace, depth + 1)
                for _ in range(self.random.randint(0, 3))
            ]
        if kind == "map":
            if depth >= self.max_depth:
                return {}
            return {
                f"{self.faker.word()}_{i}": self._value(
                    schema["values"], field, namespace, depth + 1
                )
                for i in range(self.random.randint(0, 3))
            }
        if kind == "record":
            if depth > self.max_depth:
                raise _DepthLimitError("Recursive Avro record exceeds max_depth")
            name = schema["name"]
            effective_namespace = schema.get("namespace", namespace)
            full_name = (
                name if "." in name else
                f"{effective_namespace}.{name}" if effective_namespace else name
            )
            record_namespace = full_name.rpartition(".")[0]
            return {
                item["name"]: self._value(item["type"], item["name"], record_namespace, depth + 1)
                for item in schema["fields"]
            }
        if isinstance(kind, str):
            resolved, resolved_name = self._resolve(kind, namespace)
            return self._value(resolved, field, resolved_name.rpartition(".")[0], depth)
        raise ValueError(f"Unsupported Avro schema type: {kind!r}")

    def _string(self, field: str) -> str:
        field = field.lower()
        if field == "id" or field.endswith("_id") or field in ("uuid", "event_id"):
            return str(self.faker.uuid4())
        if "email" in field:
            return self.faker.email()
        if field in ("first_name", "firstname"):
            return self.faker.first_name()
        if field in ("last_name", "lastname"):
            return self.faker.last_name()
        if field in ("name", "full_name", "customer_name"):
            return self.faker.name()
        if "company" in field:
            return self.faker.company()
        if "city" in field:
            return self.faker.city()
        if "country" in field:
            return self.faker.country()
        if "phone" in field:
            return self.faker.phone_number()
        if "address" in field:
            return self.faker.address().replace("\n", ", ")
        if "user" in field:
            return self.faker.user_name()
        if field in ("url", "website"):
            return self.faker.url()
        if field in ("ip", "ip_address"):
            return self.faker.ipv4()
        if field in ("description", "message", "text"):
            return self.faker.sentence()
        return self.faker.word()

    def _logical_value(self, kind: str, schema: dict[str, Any]) -> Any | None:
        now = self.base_time - timedelta(seconds=self.random.randint(0, 86400 * 30))
        if kind == "date":
            return date(2020, 1, 1) + timedelta(days=self.random.randint(0, 365 * 6))
        if kind in ("timestamp-millis", "timestamp-micros"):
            return now
        if kind in ("local-timestamp-millis", "local-timestamp-micros"):
            return now.replace(tzinfo=None)
        if kind in ("time-millis", "time-micros"):
            return time(
                self.random.randint(0, 23),
                self.random.randint(0, 59),
                self.random.randint(0, 59),
            )
        if kind == "uuid":
            return str(self.faker.uuid4())
        if kind == "decimal":
            precision = int(schema["precision"])
            scale = int(schema.get("scale", 0))
            value = self.random.randint(0, 10**precision - 1)
            return Decimal(value).scaleb(-scale)
        return None
