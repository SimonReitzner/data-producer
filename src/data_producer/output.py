"""JSON Lines output for generated records."""

import base64
import json
import sys
import time
from datetime import date, datetime, time as datetime_time
from decimal import Decimal
from typing import Any

from data_producer.generator import AvroFaker, records


def _json_default(value: Any) -> str:
    if isinstance(value, (datetime, date, datetime_time)):
        return value.isoformat()
    if isinstance(value, (bytes, bytearray)):
        return base64.b64encode(value).decode("ascii")
    if isinstance(value, Decimal):
        return str(value)
    raise TypeError(f"Value of type {type(value).__name__} is not JSON-serializable")


def print_records(
    generator: AvroFaker,
    *,
    count: int = 10,
    continuous: bool = False,
    interval_ms: int = 0,
) -> int:
    """Write one generated record per line without contacting Kafka."""
    sent = 0
    while continuous or sent < count:
        record = generator.record()
        sys.stdout.write(json.dumps(record, default=_json_default, ensure_ascii=False) + "\n")
        sys.stdout.flush()
        sent += 1
        if interval_ms and (continuous or sent < count):
            time.sleep(interval_ms / 1000)
    return sent
