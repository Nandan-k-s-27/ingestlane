from datetime import UTC, date, datetime, timedelta, timezone
from decimal import Decimal
from typing import Any
from uuid import UUID

import pyarrow as pa
import pytest
from hypothesis import given
from hypothesis import strategies as st

from ingestlane.config import ColumnSpec
from ingestlane.destinations.object_storage import arrow_schema
from ingestlane.model import Bounds, Malformed
from ingestlane.validation import Invalid, Validator, converter_for

T0 = datetime(2026, 1, 1, tzinfo=UTC)


def convert(kind: str, value: object) -> Any:
    return converter_for(ColumnSpec(type=kind))(value)


@pytest.mark.parametrize(
    ("kind", "value", "expected"),
    [
        ("string", "é", "é"),
        ("string", 12, "12"),
        ("string", UUID(int=1), "00000000-0000-0000-0000-000000000001"),
        ("integer", "-7", -7),
        ("integer", 3.0, 3),
        ("integer", Decimal("4.00"), 4),
        ("integer", 2**63 - 1, 2**63 - 1),
        ("decimal", 0.1, Decimal("0.1")),
        ("decimal", "1.50", Decimal("1.50")),
        ("decimal", "1e3", Decimal(1000)),
        ("decimal", Decimal("1.0000000000000"), Decimal(1)),
        ("decimal", 0, Decimal(0)),
        ("decimal", Decimal("0E-400"), Decimal(0)),
        ("decimal(5,2)", "999.99", Decimal("999.99")),
        ("boolean", True, True),
        ("boolean", 0, False),
        ("boolean", "TRUE", True),
        ("timestamp", "2026-01-01T05:30:00+05:30", T0),
        ("timestamp", "2026-01-01T00:00:00Z", T0),
        ("timestamp", datetime(2026, 1, 1), T0),
        ("timestamp", date(2026, 1, 1), T0),
    ],
)
def test_lossless_conversions(kind: str, value: object, expected: object) -> None:
    assert convert(kind, value) == expected


@pytest.mark.parametrize(
    ("kind", "value", "rule"),
    [
        ("string", 1.5, "string"),
        ("string", True, "string"),
        ("string", {"a": 1}, "string"),
        ("string", "\ud800", "string"),
        ("integer", True, "integer"),
        ("integer", "1_000", "integer"),
        ("integer", "٣", "integer"),
        ("integer", 1.5, "integer"),
        ("integer", float("nan"), "integer"),
        ("integer", 1e300, "integer"),
        ("integer", Decimal("1e999999999"), "integer"),
        ("integer", 2**63, "integer_range"),
        ("decimal", True, "decimal"),
        ("decimal", float("nan"), "decimal"),
        ("decimal", Decimal("Infinity"), "decimal"),
        ("decimal", "1,5", "decimal"),
        ("decimal", " 1", "decimal"),
        ("decimal", "", "decimal"),
        ("decimal", [1], "decimal"),
        ("decimal", Decimal("1e999999999"), "decimal_range"),
        ("decimal", "0.0000000001", "decimal_scale"),
        ("decimal(5,2)", 1000, "decimal_range"),
        ("decimal(5,2)", "1.005", "decimal_scale"),
        ("boolean", 2, "boolean"),
        ("boolean", "yes", "boolean"),
        ("timestamp", "2026-01-01T00:00:00", "timestamp_zone"),
        ("timestamp", "2026-01-01", "timestamp_zone"),
        ("timestamp", "2026-02-30T00:00:00Z", "timestamp"),
        ("timestamp", 1767225600, "timestamp"),
        ("timestamp", "0001-01-01T00:00:00+14:00", "timestamp_range"),
    ],
)
def test_anything_lossy_is_refused(kind: str, value: object, rule: str) -> None:
    with pytest.raises(Invalid) as error:
        convert(kind, value)
    assert error.value.rule == rule


@pytest.mark.parametrize("kind", ["decimal", "decimal(38,2)", "decimal(5,2)"])
def test_long_zeros_after_the_point_are_stored_exactly(kind: str) -> None:
    field = arrow_schema({"x": ColumnSpec(type=kind)}).field("x")
    for zeros in range(140):
        accepted = convert(kind, "1.5" + "0" * zeros)
        assert pa.array([accepted], type=field.type).to_pylist() == [Decimal("1.5")]


scalars = (
    st.none()
    | st.booleans()
    | st.integers()
    | st.floats()
    | st.decimals()
    | st.text(st.characters())
    | st.datetimes(timezones=st.none() | st.just(UTC) | st.just(timezone(timedelta(hours=14))))
    | st.dates()
    | st.binary()
    | st.uuids()
)
anything = st.recursive(scalars, lambda inner: st.lists(inner) | st.dictionaries(st.text(), inner), max_leaves=5)


@pytest.mark.parametrize("kind", ["string", "integer", "decimal", "decimal(10,4)", "boolean", "timestamp"])
@given(value=anything)
def test_every_accepted_value_can_be_written(kind: str, value: object) -> None:
    """Whatever arrives is either rejected with a rule or fits the Parquet column. It never crashes a run."""
    try:
        accepted = convert(kind, value)
    except Invalid as exc:
        assert exc.rule
        return
    field = arrow_schema({"x": ColumnSpec(type=kind)}).field("x")
    assert pa.array([accepted], type=field.type).to_pylist() == [accepted]


def validator(**columns: Any) -> Validator:
    specs = {
        name: ColumnSpec(**({"type": spec} if isinstance(spec, str) else spec)) for name, spec in columns.items()
    }
    return Validator(specs, "at", ["id"])


BOUNDS = Bounds(T0, lower_inclusive=False, upper=T0 + timedelta(hours=1))


def row(minutes: int, **extra: Any) -> dict[str, Any]:
    return {"id": 1, "at": T0 + timedelta(minutes=minutes)} | extra


def test_window_edges() -> None:
    check = validator(id="integer", at="timestamp")
    result = check.check([row(-1), row(0), row(1), row(60), row(61)], BOUNDS)
    assert len(result.rows) == 2
    assert (result.before, result.after) == (2, 1)
    assert result.high == T0 + timedelta(hours=1)
    assert len(check.check([row(0)], Bounds(T0, lower_inclusive=True)).rows) == 1


def test_every_problem_of_a_record_is_listed() -> None:
    result = validator(id="integer", at="timestamp", ok="boolean").check([{"id": None, "ok": "maybe"}], BOUNDS)
    problems = {(p.column, p.rule, p.message) for p in result.rejects[0].problems}
    assert ("id", "required", "is required but null") in problems
    assert ("at", "required", "is required but missing") in problems
    assert ("ok", "boolean", "expected true or false, got text") in problems


def test_a_rejected_record_still_moves_the_cursor() -> None:
    result = validator(id="integer", at="timestamp").check([row(5, id="x")], BOUNDS)
    assert result.rejects
    assert result.high == T0 + timedelta(minutes=5)


def test_an_old_invalid_record_is_not_rejected_twice() -> None:
    result = validator(id="integer", at="timestamp").check([row(-5, id="x")], BOUNDS)
    assert (result.before, result.rejects) == (1, [])


def test_nested_paths_and_optional_values() -> None:
    check = validator(id="integer", at="timestamp", login={"type": "string", "path": "user.login"})
    result = check.check([row(1, user={"login": "a"}), row(2, user=None), row(3)], BOUNDS)
    assert [values[2] for values in result.rows] == ["a", None, None]


def test_a_path_may_be_a_name_with_dots() -> None:
    check = validator(id="integer", at="timestamp", login={"type": "string", "path": "user.login"})
    result = check.check([row(1, **{"user.login": "a"}), row(2, user={"login": "b"})], BOUNDS)
    assert [values[2] for values in result.rows] == ["a", "b"]
    assert check.unexpected == set()


def test_schema_drift_is_noticed() -> None:
    check = validator(id="integer", at="timestamp", emial="string")
    check.check([row(1, email="a@example.com")], BOUNDS)
    assert check.unexpected == {"email"}
    assert check.never_seen == {"emial"}


def test_malformed_input_is_a_reject() -> None:
    result = validator(id="integer", at="timestamp").check([Malformed("{", "is not valid JSON")], BOUNDS)
    assert result.rejects[0].problems[0].rule == "malformed"
