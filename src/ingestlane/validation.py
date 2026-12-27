"""Turns raw records into typed rows, and says which rule a rejected record broke.

Nothing is repaired silently. A value is converted only when no information is lost.
"""

import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from decimal import Context, Decimal, InvalidOperation
from typing import Any
from uuid import UUID

from ingestlane.config import ColumnSpec
from ingestlane.model import Bounds, CursorValue, Malformed, Problem, Record, Reject

INT64_MIN, INT64_MAX = -(2**63), 2**63 - 1
EXACT_FLOAT = 2**53
_INTEGER = re.compile(r"[+-]?\d{1,19}", re.ASCII)
_NUMBER = re.compile(r"[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d{1,4})?", re.ASCII)
_MISSING = object()


class Invalid(Exception):
    def __init__(self, rule: str, message: str) -> None:
        super().__init__(message)
        self.rule, self.message = rule, message


def to_string(value: object) -> str:
    if isinstance(value, str):
        if not value.isascii():
            try:
                value.encode("utf-8")
            except UnicodeEncodeError:
                raise Invalid("string", "contains half of a surrogate pair, which is not valid text") from None
        return value
    if isinstance(value, int | Decimal | UUID) and not isinstance(value, bool):
        return str(value)
    raise Invalid("string", f"expected text, got {_kind(value)}")


def to_integer(value: object) -> int:
    match value:
        case bool():
            raise Invalid("integer", "expected a whole number, got boolean")
        case int():
            number = value
        case str() if _INTEGER.fullmatch(value):
            number = int(value)
        case float() if value.is_integer() and abs(value) <= EXACT_FLOAT:
            number = int(value)
        # adjusted() first: int(Decimal("1e999999999")) would try to build a number with a billion digits.
        case Decimal() if value.is_finite() and value.adjusted() < 19 and value == value.to_integral_value():
            number = int(value)
        case _:
            raise Invalid("integer", f"expected a whole number, got {_kind(value)}")
    if not INT64_MIN <= number <= INT64_MAX:
        raise Invalid("integer_range", "does not fit in 64 bits")
    return number


def decimal_converter(precision: int, scale: int) -> Callable[[object], Decimal]:
    def to_decimal(value: object) -> Decimal:
        match value:
            case bool():
                raise Invalid("decimal", "expected a number, got boolean")
            case Decimal():
                number = value
            case int():
                number = Decimal(value)
            case float():
                number = Decimal(repr(value))  # repr gives 0.1, Decimal(0.1) gives 55 digits
            case str() if _NUMBER.fullmatch(value):
                try:
                    number = Decimal(value)
                except InvalidOperation:  # pragma: no cover - the pattern already excludes this
                    raise Invalid("decimal", "expected a number, got text") from None
            case _:
                raise Invalid("decimal", f"expected a number, got {_kind(value)}")
        if not number.is_finite():
            raise Invalid("decimal", "is not a finite number")
        if not number:
            return Decimal(0)
        if number.adjusted() >= precision - scale:
            raise Invalid("decimal_range", f"does not fit in decimal({precision},{scale})")
        _, digits, exponent = number.as_tuple()
        places = -int(exponent)
        if places > scale and places - (len(digits) - len(bytes(digits).rstrip(b"\0"))) > scale:  # 1.500 is 1.5
            raise Invalid("decimal_scale", f"has more than {scale} decimal places; rounding would change it")
        if places > scale:  # only zeros are cut; Arrow stores some numbers with more than 38 digits wrongly
            return number.quantize(Decimal(1).scaleb(-scale), context=Context(prec=38))
        return number

    return to_decimal


def parse_number(text: str) -> Decimal | str:
    """For `json.loads(parse_float=...)`. A number too large for Decimal stays text: only its record fails."""
    try:
        return Decimal(text)
    except InvalidOperation:
        return text


def to_boolean(value: object) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, int) and value in (0, 1):  # databases without a boolean type
        return bool(value)
    if isinstance(value, str) and value.lower() in ("true", "false"):
        return value.lower() == "true"
    raise Invalid("boolean", f"expected true or false, got {_kind(value)}")


def to_timestamp(value: object) -> datetime:
    match value:
        case datetime():
            # A database column without a time zone. The library treats it as UTC, see docs/design.md.
            stamp = value if value.tzinfo else value.replace(tzinfo=UTC)
        case date():
            stamp = datetime(value.year, value.month, value.day, tzinfo=UTC)
        case str():
            try:
                stamp = datetime.fromisoformat(value)
            except ValueError:
                raise Invalid("timestamp", "expected an ISO 8601 timestamp") from None
            if stamp.tzinfo is None:
                raise Invalid("timestamp_zone", "has no time zone, so the moment is unknown")
        case _:
            raise Invalid("timestamp", f"expected an ISO 8601 timestamp, got {_kind(value)}")
    try:
        return stamp.astimezone(UTC)
    except OverflowError:
        raise Invalid("timestamp_range", "is out of range") from None


def _kind(value: object) -> str:
    match value:
        case bool():
            return "boolean"
        case str():
            return "text"
        case int() | float() | Decimal():
            return "a number"
        case Mapping():
            return "an object"
        case list() | tuple():
            return "a list"
        case _:
            return type(value).__name__


def converter_for(spec: ColumnSpec) -> Callable[[object], Any]:
    if (size := spec.decimal_size) is not None:
        return decimal_converter(*size)
    return {"string": to_string, "integer": to_integer, "boolean": to_boolean, "timestamp": to_timestamp}[
        spec.type
    ]


def lookup(record: object, path: Sequence[str]) -> object:
    """Follow a path through nested objects. Returns the `_MISSING` marker if any step is absent.

    A name may contain the dot itself, such as `@odata.nextLink`, so the whole path is tried as one name too.
    """
    found = record
    for part in path:
        if not isinstance(found, Mapping) or part not in found:
            whole = ".".join(path)
            return record[whole] if isinstance(record, Mapping) and whole in record else _MISSING
        found = found[part]
    return found


def is_missing(value: object) -> bool:
    return value is _MISSING


@dataclass(slots=True)
class Validated:
    rows: list[tuple[Any, ...]] = field(default_factory=list)
    rejects: list[Reject] = field(default_factory=list)
    high: CursorValue | None = None
    before: int = 0
    """Records an earlier window already delivered."""
    after: int = 0
    """Records newer than the window. The next run reads them."""


class Validator:
    """Compiled once per run. Also applies the window, so every connector gets exact boundaries for free."""

    def __init__(
        self, columns: Mapping[str, ColumnSpec], cursor_field: str | None, key: Sequence[str] = ()
    ) -> None:
        required = {name for name, spec in columns.items() if spec.required} | {*key, cursor_field}
        self._columns = [
            (
                name,
                tuple((spec.path or name).split(".")) if spec.path else (name,),
                converter_for(spec),
                name in required,
            )
            for name, spec in columns.items()
        ]
        self._cursor = next((column for column in self._columns if column[0] == cursor_field), None)
        self._known = {name for _, path, _, _ in self._columns for name in (path[0], ".".join(path))}
        self.unexpected: set[str] = set()
        """Fields the source sent that no column asks for."""
        self.never_seen = {name for name, _, _, _ in self._columns}
        """Columns absent from every record so far. Usually a typo in the definition."""

    def check(self, records: Sequence[Record | Malformed], bounds: Bounds) -> Validated:
        out = Validated()
        for index, record in enumerate(records):
            if isinstance(record, Malformed):
                out.rejects.append(Reject(index, (Problem(None, "malformed", record.reason),), record))
                continue
            if self._cursor is not None:
                stamp = self._cursor_value(record)
                if stamp is not None:
                    if bounds.is_before(stamp):
                        out.before += 1
                        continue
                    if bounds.is_after(stamp):
                        out.after += 1
                        continue
                    # A rejected record counts too, or it would be read and rejected again on every run.
                    if out.high is None or stamp > out.high:  # type: ignore[operator]
                        out.high = stamp
            row, problems = self._convert(record)
            if problems:
                out.rejects.append(Reject(index, tuple(problems), record))
            else:
                out.rows.append(tuple(row))
        return out

    def _cursor_value(self, record: Record) -> CursorValue | None:
        assert self._cursor is not None  # noqa: S101 - narrows the type; the caller checked
        _, path, convert, _ = self._cursor
        try:
            value: CursorValue = convert(lookup(record, path))
        except Invalid:
            return None  # reported with the other problems of this record
        return value

    def _convert(self, record: Record) -> tuple[list[Any], list[Problem]]:
        row: list[Any] = []
        problems: list[Problem] = []
        if not self._known.issuperset(record):
            self.unexpected.update(str(name) for name in record.keys() - self._known)
        for name, path, convert, required in self._columns:
            value = record.get(name, _MISSING) if len(path) == 1 and path[0] == name else lookup(record, path)
            if value is not _MISSING:
                self.never_seen.discard(name)
            if value is None or value is _MISSING:
                if required:
                    state = "missing" if value is _MISSING else "null"
                    problems.append(Problem(name, "required", f"is required but {state}"))
                row.append(None)
                continue
            try:
                row.append(convert(value))
            except Invalid as exc:
                problems.append(Problem(name, exc.rule, exc.message))
        return row, problems
