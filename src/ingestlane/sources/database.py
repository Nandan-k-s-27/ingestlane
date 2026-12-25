"""Any database SQLAlchemy can talk to, read with keyset paging.

Each page asks for the rows after the last one, ordered by (cursor, key). Unlike OFFSET this stays correct when
rows are added, and page 10,000 is as fast as page 1.
"""

import time
from collections.abc import Callable, Iterator, Sequence
from datetime import UTC, date, datetime
from typing import Annotated, Any, ClassVar, Literal

import sqlalchemy as sa
import structlog
from pydantic import Field
from sqlalchemy.exc import DBAPIError, NoSuchTableError, SQLAlchemyError

from ingestlane.codec import decode, encode
from ingestlane.config import Pipeline, SecretRef, SourceConfig
from ingestlane.errors import ConfigError, SourceError
from ingestlane.http.client import RetryPolicy
from ingestlane.model import Batch, Bounds, CursorValue, Position
from ingestlane.validation import Invalid, to_integer, to_timestamp

log = structlog.get_logger("ingestlane")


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
    ) -> None:
        self._config, self._columns = config, tuple(columns)
        self._retry, self._sleep = retry or RetryPolicy(attempts=4), sleep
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
        )

    def close(self) -> None:
        self._engine.dispose()

    def _prepare(self, cursor: str, key: tuple[str, ...], cursor_type: str) -> None:
        """Read the real table definition, so a wrong name fails here with a list of what exists."""
        schema, _, name = self._config.table.rpartition(".")
        try:
            table = sa.Table(name, sa.MetaData(), schema=schema or None, autoload_with=self._engine)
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
        self._convert: Callable[[object], CursorValue] = to_timestamp if cursor_type == "timestamp" else to_integer
        self._ordered: Any = self._cursor

    def plan(self, bounds: Bounds, now: datetime) -> Bounds | None:
        self._check_nulls()
        self._choose_order_expression()
        newest = sa.func.max(self._ordered, type_=self._cursor.type)
        query = sa.select(newest).where(self._from(bounds))
        if isinstance(bounds.lower, datetime):
            # One bad row dated 2099 would otherwise move the cursor past everything that follows.
            limit = self._bind(now)
            query = query.where(self._ordered <= limit)
            if self._rows(sa.select(sa.literal(1)).where(self._ordered > limit).limit(1)):
                log.warning("rows_dated_in_the_future_are_deferred", table=self._config.table)
        upper = self._rows(query)[0][0]
        if upper is None:
            return None
        return Bounds(bounds.lower, bounds.lower_inclusive, self._canonical(upper))

    def read(self, bounds: Bounds, position: Position | None) -> Iterator[Batch]:
        self._choose_order_expression()
        if bounds.upper is None:
            raise SourceError("a database window needs an upper bound")
        order = [self._ordered, *(self._table.c[name] for name in self._key)]
        names = tuple(dict.fromkeys((*self._columns, self._cursor.name, *self._key)))
        base = (
            sa.select(*(self._table.c[name] for name in names))
            .where(self._ordered <= self._bind(bounds.upper))
            .order_by(*order)
            .limit(self._config.batch_size + 1)  # one extra row shows whether the key is unique at the boundary
        )
        at = [names.index(name) for name in (self._cursor.name, *self._key)]
        width = len(self._columns)
        last = None if position is None else tuple(decode(part) for part in position["after"])
        while True:
            rows = self._rows(base.where(self._from(bounds) if last is None else _after(order, last)))
            page = rows[: self._config.batch_size]
            if not page:
                return
            if last is not None and tuple(page[0][i] for i in at) == last:
                raise SourceError(
                    f"{self._cursor.name} or the key is more precise in the database than in Python, "
                    "so paging cannot move past a row"
                )
            last = tuple(page[-1][i] for i in at)
            more = len(rows) > len(page)
            if more and tuple(rows[-1][i] for i in at) == last:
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

        SQLAlchemy writes the long form, CURRENT_TIMESTAMP writes the short one. Pad them, but only if a short
        one exists, because the padded expression cannot use an index.
        """
        if self._engine.dialect.name != "sqlite" or not isinstance(self._cursor.type, sa.DateTime):
            return
        text = sa.type_coerce(self._cursor, sa.String)
        short = sa.select(sa.literal(1)).where(self._cursor.is_not(None), sa.func.length(text) != 26).limit(1)
        if self._rows(short):
            padded = sa.case(
                (sa.func.length(text) == 19, text.concat(".000000")),
                else_=sa.func.substr(text.concat("000000"), 1, 26),
            )
            self._ordered = sa.type_coerce(padded, self._cursor.type)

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
            except (SQLAlchemyError, ValueError) as exc:  # ValueError: a value the driver cannot parse
                raise SourceError(f"reading {self._config.table!r} failed: {_reason(exc)}") from exc
        raise AssertionError("unreachable: attempts is at least 1")


def _after(order: Sequence[Any], last: Sequence[Any]) -> sa.ColumnElement[bool]:
    """(a, b) > (x, y) written out, because not every database supports comparing rows."""
    options = [
        sa.and_(*(column == value for column, value in zip(order[:i], last[:i], strict=True)), order[i] > last[i])
        for i in range(len(order))
    ]
    return sa.and_(order[0] >= last[0], sa.or_(*options))  # the first part lets the database use an index


def _connect(dsn: SecretRef) -> sa.Engine:
    try:
        # hide_parameters keeps row values out of error messages.
        return sa.create_engine(dsn.resolve().get_secret_value(), pool_pre_ping=True, hide_parameters=True)
    except ModuleNotFoundError as exc:
        raise ConfigError(f"the database driver {exc.name!r} is not installed") from exc
    except (SQLAlchemyError, ValueError):
        raise ConfigError(f"{dsn.env} does not contain a valid SQLAlchemy database URL") from None


def _reason(exc: Exception) -> str:
    original = getattr(exc, "orig", None) or exc
    lines = str(original).strip().splitlines()
    return f"{type(original).__name__}: {lines[0] if lines else 'no details'}"
