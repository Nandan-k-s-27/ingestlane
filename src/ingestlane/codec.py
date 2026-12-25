"""Lossless JSON encoding for checkpoint values.

A paging key must come back from the checkpoint as exactly the value the database returned. Plain JSON would
turn a Decimal into a float and a timestamp into text, and the comparison `key > last_key` would then be wrong.
"""

from collections.abc import Callable
from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Any
from uuid import UUID

from ingestlane.errors import CheckpointError

_DECODERS: dict[str, Callable[[str], Any]] = {
    "int": int,
    "str": str,
    "float": float.fromhex,
    "decimal": Decimal,
    "timestamp": datetime.fromisoformat,
    "date": date.fromisoformat,
    "uuid": UUID,
    "bytes": bytes.fromhex,
}


def encode(value: object) -> list[str]:
    """Return a `[type, text]` pair."""
    match value:
        case bool():
            raise TypeError("a boolean cannot be used as a cursor or key")
        case int():
            return ["int", str(value)]
        case str():
            return ["str", value]
        case float():
            return ["float", value.hex()]
        case Decimal():
            return ["decimal", str(value)]
        case datetime():
            normal = value if value.tzinfo is None else value.astimezone(UTC)
            return ["timestamp", normal.isoformat()]
        case date():
            return ["date", value.isoformat()]
        case UUID():
            return ["uuid", str(value)]
        case bytes():
            return ["bytes", value.hex()]
        case _:
            raise TypeError(f"{type(value).__name__} cannot be used as a cursor or key")


def decode(pair: object) -> Any:
    match pair:
        case [str(tag), str(text)] if tag in _DECODERS:
            try:
                return _DECODERS[tag](text)
            except (ValueError, ArithmeticError) as exc:
                raise CheckpointError(f"checkpoint holds an unreadable {tag} value") from exc
        case _:
            raise CheckpointError("checkpoint holds a value in an unknown format")
