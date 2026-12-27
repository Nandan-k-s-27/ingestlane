"""Any database SQLAlchemy can talk to, read with keyset paging.

Each page asks for the rows after the last one, ordered by (cursor, key). Unlike OFFSET this stays correct when
rows are added, and page 10,000 is as fast as page 1.
"""

import time
from collections.abc import Callable, Iterator, Sequence
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from typing import Annotated, Any, ClassVar, Literal

import sqlalchemy as sa
import structlog
from pydantic import Field
from sqlalchemy.dialects import sqlite
from sqlalchemy.exc import DBAPIError, NoSuchModuleError, NoSuchTableError, SQLAlchemyError

from ingestlane.codec import decode, encode
from ingestlane.config import Pipeline, SecretRef, SourceConfig
from ingestlane.errors import ConfigError, PositionExpired, SourceError
from ingestlane.http.client import RetryPolicy
from ingestlane.model import Batch, Bounds, CursorValue, Position
from ingestlane.validation import Invalid, to_integer, to_timestamp

log = structlog.get_logger("ingestlane")

_ONE_MICROSECOND = timedelta(microseconds=1)
_DAY = "[0-9]" * 4 + "-" + "[0-9]" * 2 + "-" + "[0-9]" * 2
_CLOCK = ":".join(["[0-9]" * 2] * 3)
_FRACTION = "." + "[0-9]" * 6


class DatabaseConfig(SourceConfig):
    identity: ClassVar[tuple[str, ...]] = ("table",)

    type: Literal["database"]
    dsn: SecretRef
    table: Annotated[str, Field(min_length=1)]
    """`table` or `schema.table`."""
    batch_size: Annotated[int, Field(gt=0, le=100_000)] = 10_000

    def check(self, pipeline: Pipeline[Any]) -> None:
        nested = [name for name, spec in pipeline.columns.items() if spec.path]
        if nested:
            raise ValueError(f"path is not supported for database columns: {', '.join(nested)}")

    def warnings(self) -> list[str]:
        return [] if self.dsn.is_set else [f"environment variable {self.dsn.env} is not set"]


class DatabaseSource:
    config_model: ClassVar[type[SourceConfig]] = DatabaseConfig

    def __init__(
        self,
        config: DatabaseConfig,
        *,
        cursor: str,
        columns: Sequence[str],
        key: Sequence[str] = (),
        cursor_type: Literal["timestamp", "integer"] = "timestamp",
        retry: RetryPolicy | None = None,
        sleep: Callable[[float], None] = time.sleep,
        finished_days_only: bool = False,
    ) -> None:
        """`finished_days_only` leaves today's rows of a DATE cursor for tomorrow. The cursor cannot tell a row
        added in the evening from one that was read in the morning, so without an overlap it would be lost."""
        self._config, self._columns = config, tuple(columns)
        self._retry, self._sleep = retry or RetryPolicy(attempts=4), sleep
        self._finished_days_only = finished_days_only
        self._engine = _connect(config.dsn)
        try:
            self._prepare(cursor, tuple(key), cursor_type)
        except BaseException:
            self._engine.dispose()
            raise

    @classmethod
    def create(cls, pipeline: Pipeline[Any]) -> "DatabaseSource":
        return cls(
            pipeline.source,
            cursor=pipeline.cursor.field or "",
            columns=tuple(pipeline.columns),
            key=pipeline.key,
            cursor_type=pipeline.cursor_type,
            finished_days_only=not pipeline.cursor.overlap,
        )

    def close(self) -> None:
        self._engine.dispose()

    def _prepare(self, cursor: str, key: tuple[str, ...], cursor_type: str) -> None:
        """Read the real table definition, so a wrong name fails here with a list of what exists."""
        schema, _, name = self._config.table.rpartition(".")
        try:
            table = sa.Table(
                name, sa.MetaData(), schema=schema or None, autoload_with=self._engine, resolve_fks=False
            )
        except NoSuchTableError:
            raise ConfigError(f"table {self._config.table!r} does not exist or is not visible") from None
        except SQLAlchemyError as exc:
            raise SourceError(f"cannot connect to the database: {_reason(exc)}") from exc
        self._key = key or tuple(column.name for column in table.primary_key.columns)
        if not self._key:
            raise ConfigError(
                f"table {self._config.table!r} has no primary key; set key to columns that are unique"
            )
        missing = [column for column in (*self._columns, cursor, *self._key) if column not in table.c]
        if missing:
            raise ConfigError(
                f"table {self._config.table!r} has no column {', '.join(dict.fromkeys(missing))}; "
                f"it has {', '.join(table.c.keys())}"
            )
        self._table, self._cursor = table, table.c[cursor]
        kind = self._cursor.type
        if cursor_type == "timestamp" and not isinstance(kind, sa.DateTime | sa.Date):
            raise ConfigError(f"cursor column {cursor!r} is {kind} in the database, not a date or timestamp")
        if cursor_type == "integer" and isinstance(kind, sa.String):
            raise ConfigError(f"cursor column {cursor!r} is {kind} in the database; as text, 10 sorts before 9")
        self._convert: Callable[[object], CursorValue] = to_timestamp if cursor_type == "timestamp" else to_integer
        self._stored: dict[str, Any] = {}
        """SQLite columns to page by exactly as they are stored. A key only needs some fixed order, and the value
        that SQLAlchemy makes of a timestamp or a NUMERIC is not always the one that SQLite compares."""
        if self._engine.dialect.name == "sqlite":
            exact = [name for name in self._key if isinstance(table.c[name].type, sa.DateTime | sa.Numeric)]
            exact += [cursor] if isinstance(kind, sa.Numeric) else []
            self._stored = {name: sa.type_coerce(table.c[name], sa.types.NullType()) for name in exact}
        self._ordered: Any = (
            self._stored[cursor] if isinstance(kind, sa.Numeric) and self._stored else self._cursor
        )

    def plan(self, bounds: Bounds, now: datetime) -> Bounds | None:
        self._check_nulls()
        self._choose_order_expression()
        newest = sa.func.max(self._ordered, type_=self._selected(self._cursor).type)
        query = sa.select(newest).where(self._from(bounds))
        if isinstance(bounds.lower, datetime):
            # One bad row dated 2099 would otherwise move the cursor past everything that follows.
            limit = self._bind(now)
            if self._finished_days_only and isinstance(self._cursor.type, sa.Date):
                log.info("rows_of_today_are_left_for_tomorrow", table=self._config.table, today=str(limit))
                query = query.where(self._ordered < limit)
            else:
                query = query.where(self._ordered <= limit)
            if self._rows(sa.select(sa.literal(1)).where(self._ordered > limit).limit(1)):
                log.warning("rows_dated_in_the_future_are_deferred", table=self._config.table)
        upper = self._rows(query)[0][0]
        if upper is None:
            return None
        return Bounds(bounds.lower, bounds.lower_inclusive, self._include_fractions(self._canonical(upper)))

    def _include_fractions(self, newest: CursorValue) -> CursorValue:
        """A database may keep more than microseconds. The newest row is then just above the value Python sees."""
        if not isinstance(newest, datetime) or isinstance(self._cursor.type, sa.Date):
            return newest
        above = newest + _ONE_MICROSECOND
        between = sa.and_(self._ordered > self._bind(newest), self._ordered < self._bind(above))
        return above if self._rows(sa.select(sa.literal(1)).where(between).limit(1)) else newest

    def read(self, bounds: Bounds, position: Position | None) -> Iterator[Batch]:
        self._choose_order_expression()
        if bounds.upper is None:
            raise SourceError("a database window needs an upper bound")
        order = [self._ordered, *(self._stored.get(name, self._table.c[name]) for name in self._key)]
        # A column may be selected twice: converted for the record, and as stored for paging.
        exact_cursor = self._cursor.name in self._stored and self._ordered is self._stored[self._cursor.name]
        paging = [(self._cursor.name, exact_cursor), *((name, name in self._stored) for name in self._key)]
        parts = list(dict.fromkeys([*((name, False) for name in self._columns), *paging]))
        base = (
            sa.select(
                *(self._stored[n].label(None) if raw else self._selected(self._table.c[n]) for n, raw in parts)
            )
            .where(self._ordered <= self._bind(bounds.upper))
            .order_by(
                *dict.fromkeys(order)
            )  # the cursor may be in the key; SQL Server refuses to sort by it twice
        )
        at = [parts.index(part) for part in paging]
        width = len(self._columns)
        last = None if position is None else tuple(decode(part) for part in position["after"])
        if last is not None and any(
            raw and isinstance(value, datetime | Decimal) for (_, raw), value in zip(paging, last, strict=True)
        ):
            raise PositionExpired("an older version saved a converted key, which may not match the stored one")
        tied = True  # after a restart nobody knows whether the next row shares the cursor value
        while True:
            rows = self._page(base, order, bounds, last, tied)
            page = rows[: self._config.batch_size]
            if not page:
                return
            if last is not None and any(self._place(row, at) == last for row in page):
                raise SourceError(
                    f"{self._cursor.name} or the key is more precise in the database than in Python, "
                    "so paging cannot move past a row"
                )
            last = self._place(page[-1], at)
            more = len(rows) > len(page)
            extra = self._place(rows[-1], at)
            tied = more and extra[0] == last[0]
            if tied and self._same_place(order, last, extra):
                raise SourceError(
                    f"two rows share the same {self._cursor.name} and key ({', '.join(self._key)}). "
                    "Paging would lose one of them; set key to columns that are unique"
                )
            try:
                after = [encode(part) for part in last]
            except TypeError as exc:
                raise ConfigError(f"the key of {self._config.table!r} cannot be used for paging: {exc}") from exc
            yield Batch([dict(zip(self._columns, row[:width], strict=True)) for row in page], {"after": after})
            if not more:
                return

    def _place(self, row: sa.Row[Any], at: Sequence[int]) -> tuple[Any, ...]:
        """Cursor and key of a row. In SQLite one moment may be stored with and without a Z, and Python would
        call those two different."""
        cursor, *key = (row[i] for i in at)
        return (self._bind(cursor) if isinstance(cursor, datetime) and cursor.tzinfo else cursor, *key)

    def _page(
        self, base: sa.Select[Any], order: Sequence[Any], bounds: Bounds, last: tuple[Any, ...] | None, tied: bool
    ) -> list[sa.Row[Any]]:
        """The next page and one row more, which shows whether the key is unique at the boundary.

        (a, b) > (x, y) is asked in steps, first `a = x AND b > y`, then `a > x`. Each step can start at the right
        place in an index. One condition with OR reads every row that shares x again for each page.
        """
        want = self._config.batch_size + 1
        if last is None:
            return list(self._rows(base.where(self._from(bounds)).limit(want)))
        rows: list[sa.Row[Any]] = []
        for depth in range(len(order) - 1 if tied else 0, -1, -1):
            same = [column == value for column, value in zip(order[:depth], last[:depth], strict=True)]
            rows += self._rows(base.where(*same, order[depth] > last[depth]).limit(want - len(rows)))
            if len(rows) == want:
                break
        return rows

    def _same_place(self, order: Sequence[Any], last: tuple[Any, ...], extra: tuple[Any, ...]) -> bool:
        """Ask the database, because a column that ignores case has 'a' = 'A'."""
        if last == extra:
            return True
        both = [column == value for row in (last, extra) for column, value in zip(order, row, strict=True)]
        return bool(self._rows(sa.select(sa.literal(1)).select_from(self._table).where(*both).limit(1)))

    def _selected(self, column: sa.Column[Any]) -> sa.ColumnElement[Any]:
        if self._engine.dialect.name == "sqlite" and isinstance(column.type, sa.Numeric):
            places = 10 if column.type.scale is None else column.type.scale  # what SQLAlchemy uses
            return sa.type_coerce(column, _SqliteNumeric(places)).label(column.name)
        return column

    def _check_nulls(self) -> None:
        """NULL is neither smaller nor larger than anything, so keyset paging would skip these rows silently."""
        for name in self._key:
            column = self._table.c[name]
            if column.nullable and self._rows(sa.select(sa.literal(1)).where(column.is_(None)).limit(1)):
                raise SourceError(f"key column {name!r} contains NULL, so rows cannot be ordered reliably")
        if self._cursor.nullable:
            query = sa.select(sa.literal(1)).where(self._cursor.is_(None)).limit(1)
            if self._rows(query):
                log.warning(
                    "rows_without_cursor_are_never_read", table=self._config.table, column=self._cursor.name
                )

    def _choose_order_expression(self) -> None:
        """SQLite compares timestamps as text, and '12:00:00' sorts before '12:00:00.000000'.

        SQLAlchemy writes the long form, CURRENT_TIMESTAMP a short one, and other programs write a T or a Z. If a
        table has one form that sorts correctly, compare in that form, so that an index helps. Otherwise bring
        every value into the long form.
        """
        column = self._cursor
        if self._engine.dialect.name != "sqlite" or not isinstance(column.type, sa.DateTime):
            return
        text, func = sa.type_coerce(column, sa.String), sa.func
        short = f"{_DAY}[ T]{_CLOCK}"
        plain = text.op("GLOB")(sa.case((func.length(text) == 19, short), else_=short + _FRACTION))
        form: Any = sa.select(func.length(text), func.substr(text, 11, 1), plain)
        forms = [tuple(row) for row in self._rows(form.where(column.is_not(None)).distinct().limit(2))]
        if not forms or (len(forms) == 1 and forms[0][2]):
            length, separator, _ = forms[0] if forms else (26, " ", True)
            self._ordered = column
            if (length, separator) != (26, " "):
                storage = f"%(year)04d-%(month)02d-%(day)02d{separator}%(hour)02d:%(minute)02d:%(second)02d"
                storage += ".%(microsecond)06d" if length == 26 else ""
                self._ordered = sa.type_coerce(column, sqlite.DATETIME(storage_format=storage))  # type: ignore[no-untyped-call]
            return
        clean = func.replace(func.replace(func.replace(text, "T", " "), "Z", ""), "+00:00", "")
        padded = sa.case(
            (func.length(clean) == 10, clean.concat(" 00:00:00.000000")),
            (func.length(clean) == 19, clean.concat(".000000")),
            else_=func.substr(clean.concat("000000"), 1, 26),
        )
        strange = sa.and_(column.is_not(None), sa.not_(padded.op("GLOB")(f"{_DAY} {_CLOCK}{_FRACTION}")))
        if self._rows(sa.select(sa.literal(1)).where(strange).limit(1)):
            raise SourceError(
                f"reading {self._config.table!r} failed: {column.name!r} holds text that is not a UTC "
                "timestamp such as 2026-01-01 00:00:00, so rows cannot be ordered"
            )
        self._ordered = sa.type_coerce(padded, column.type)

    def _from(self, bounds: Bounds) -> sa.ColumnElement[bool]:
        lower = self._bind(bounds.lower)
        condition: sa.ColumnElement[bool] = (
            self._ordered >= lower if bounds.lower_inclusive else self._ordered > lower
        )
        return condition

    def _bind(self, value: CursorValue) -> Any:
        """A UTC moment in the form the column stores. A column without a time zone is taken as UTC."""
        if not isinstance(value, datetime):
            return value
        if isinstance(self._cursor.type, sa.Date):
            return value.astimezone(UTC).date()
        aware = bool(getattr(self._cursor.type, "timezone", False))
        return value if aware else value.astimezone(UTC).replace(tzinfo=None)

    def _canonical(self, value: datetime | date | int) -> CursorValue:
        try:
            return self._convert(value)
        except Invalid as exc:
            raise SourceError(f"cursor column {self._cursor.name!r} {exc.message}") from exc

    def _rows(self, query: sa.Select[Any]) -> Sequence[sa.Row[Any]]:
        """Run a read. A dropped connection is retried, a wrong query is not."""
        for attempt in range(self._retry.attempts):
            try:
                with self._engine.connect() as connection:
                    return connection.execute(query).all()
            except DBAPIError as exc:
                if not exc.connection_invalidated or attempt == self._retry.attempts - 1:
                    raise SourceError(f"reading {self._config.table!r} failed: {_reason(exc)}") from exc
                log.warning("database_connection_lost_retrying", table=self._config.table)
                self._sleep(self._retry.delay(attempt))
            except ValueError as exc:  # its text may hold the value
                raise SourceError(
                    f"reading {self._config.table!r} failed: {type(exc).__name__}: the driver cannot read a value"
                ) from exc
            except SQLAlchemyError as exc:
                raise SourceError(f"reading {self._config.table!r} failed: {_reason(exc)}") from exc
        raise AssertionError("unreachable: attempts is at least 1")


class _SqliteNumeric(sa.types.UserDefinedType[Any]):
    """SQLite keeps an integer or a float. SQLAlchemy makes both a float, which changes integers above 2**53.

    Only for reading: comparisons use the value as it is stored.
    """

    cache_ok = True

    def __init__(self, places: int) -> None:
        self.places = places

    def result_processor(self, dialect: sa.Dialect, coltype: object) -> Callable[[Any], Any]:  # noqa: ARG002
        def process(value: Any) -> Any:
            match value:
                case int():
                    return Decimal(f"{value}.{'0' * self.places}")
                case float():
                    return Decimal(f"{value:.{self.places}f}")
                case _:
                    return value

        return process


def _connect(dsn: SecretRef) -> sa.Engine:
    try:
        url = sa.make_url(dsn.resolve().get_secret_value())
        if "@" in (url.host or ""):  # part of the password; the driver would print it as an unknown host
            raise ConfigError(f"the password in {dsn.env} contains a special character; write @ as %40")
        # hide_parameters keeps row values out of error messages.
        return sa.create_engine(url, pool_pre_ping=True, hide_parameters=True)
    except NoSuchModuleError:
        raise ConfigError(
            f"SQLAlchemy does not know the database type in {dsn.env}; correct it, or install the package for it"
        ) from None
    except ModuleNotFoundError as exc:
        raise ConfigError(f"the database driver {exc.name!r} is not installed") from exc
    except (SQLAlchemyError, ValueError):
        raise ConfigError(f"{dsn.env} does not contain a valid SQLAlchemy database URL") from None


def _reason(exc: Exception) -> str:
    original = getattr(exc, "orig", None) or exc
    lines = str(original).strip().splitlines()
    return f"{type(original).__name__}: {lines[0] if lines else 'no details'}"
