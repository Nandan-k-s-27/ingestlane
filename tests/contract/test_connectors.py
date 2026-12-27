"""The same checks for every connector. A new connector only has to say how to make its data."""

import json
import os
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest import SkipTest

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import sqlalchemy as sa

from examples.demo_api.server import TOKEN, make_orders, running
from ingestlane.model import Batch, Bounds, Position, Source
from ingestlane.registry import Connector
from ingestlane.sources.database import DatabaseConfig, DatabaseSource
from ingestlane.sources.object_storage import ObjectStorageConfig, ObjectStorageSource
from ingestlane.sources.rest import RestConfig, RestSource
from ingestlane.testing import SourceCase, SourceContract

T0 = datetime(2026, 1, 1, tzinfo=UTC)
NOW = T0 + timedelta(days=1)


class TestRest(SourceContract):
    @pytest.fixture(autouse=True)
    def _server(self, monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
        monkeypatch.setenv("TOKEN", TOKEN)
        with running([]) as self.server:
            yield

    def make(self, records: int) -> SourceCase:
        self.server.orders = make_orders(records)
        config = RestConfig.model_validate(
            {
                "type": "rest",
                "base_url": self.server.url,
                "path": "/v1/orders",
                "params": {"limit": 3},
                "token": {"env": "TOKEN"},
                "next_cursor_path": "meta.next_cursor",
                "rate_limit": {"requests": 10_000},
            }
        )
        return SourceCase(
            open=lambda: RestSource(config),
            bounds=Bounds(T0, True),
            now=NOW,
            identify=lambda record: record["order_id"],
            add_newer=lambda: self.server.orders.append(make_orders(records + 1)[-1]),
            move_first=lambda: self.server.orders.pop(0),
        )


class TestDatabase(SourceContract):
    @pytest.fixture(autouse=True)
    def _folder(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        self.url = f"sqlite:///{(tmp_path / 'db').as_posix()}"
        monkeypatch.setenv("DSN", self.url)

    def insert(self, numbers: range) -> None:
        engine = sa.create_engine(self.url)
        with engine.begin() as connection:
            connection.execute(
                sa.text("CREATE TABLE IF NOT EXISTS t (id INTEGER PRIMARY KEY, at TIMESTAMP NOT NULL)")
            )
            for number in numbers:
                at = f"2026-01-01 00:{number // 4:02d}:00.000000"  # groups of four share a timestamp
                connection.execute(sa.text("INSERT INTO t VALUES (:id, :at)"), {"id": number, "at": at})
        engine.dispose()

    def delete_first(self) -> None:
        engine = sa.create_engine(self.url)
        with engine.begin() as connection:
            connection.execute(sa.text("DELETE FROM t WHERE id = 0"))
        engine.dispose()

    def make(self, records: int) -> SourceCase:
        self.insert(range(records))
        config = DatabaseConfig.model_validate(
            {"type": "database", "dsn": {"env": "DSN"}, "table": "t", "batch_size": 3}
        )
        return SourceCase(
            open=lambda: DatabaseSource(config, cursor="at", columns=["id", "at"]),
            bounds=Bounds(T0, True),
            now=NOW,
            identify=lambda record: record["id"],
            add_newer=lambda: self.insert(range(40, 41)),
            move_first=self.delete_first,
        )


@pytest.mark.parametrize("kind", ["csv", "jsonl", "parquet"])
class TestObjectStorage(SourceContract):
    @pytest.fixture(autouse=True)
    def _folder(self, tmp_path: Path, kind: str) -> None:
        self.folder, self.kind = tmp_path, kind

    def add(self, name: str, numbers: range, at: datetime) -> None:
        path = self.folder / f"{name}.{self.kind}"
        if self.kind == "parquet":
            pq.write_table(pa.table({"id": pa.array(numbers, pa.int64())}), path)
        elif self.kind == "csv":
            path.write_text("id\n" + "".join(f"{n}\n" for n in numbers))
        else:
            path.write_text("".join(json.dumps({"id": n}) + "\n" for n in numbers))
        os.utime(path, (at.timestamp(), at.timestamp()))

    def make(self, records: int) -> SourceCase:
        for start in range(0, records, 5):
            self.add(f"part{start}", range(start, min(start + 5, records)), T0 + timedelta(minutes=1))
        config = ObjectStorageConfig.model_validate(
            {"type": "object_storage", "url": str(self.folder), "format": self.kind, "batch_size": 2}
        )
        return SourceCase(
            open=lambda: ObjectStorageSource(config, ("id",)),
            bounds=Bounds(T0, True),
            now=NOW,
            identify=lambda record: record["id"],
            add_newer=lambda: self.add("a_new_one", range(100, 105), T0 + timedelta(hours=1)),
        )


class OffsetSource:
    """Pages by index, which is wrong: when a record leaves the list, the next one is skipped."""

    def __init__(self, records: list[int]) -> None:
        self.records = records

    def plan(self, bounds: Bounds, now: datetime) -> Bounds | None:
        return Bounds(bounds.lower, bounds.lower_inclusive, now)

    def read(self, bounds: Bounds, position: Position | None) -> Iterator[Batch]:
        for at in range(position["at"] if position else 0, len(self.records), 3):
            yield Batch([{"id": number} for number in self.records[at : at + 3]], {"at": at + 3}, high=T0)

    def close(self) -> None: ...


class _Offset(SourceContract):
    def make(self, records: int) -> SourceCase:
        numbers = list(range(records))
        return SourceCase(
            open=lambda: OffsetSource(numbers),
            bounds=Bounds(T0, True),
            now=NOW,
            identify=lambda record: record["id"],
            move_first=lambda: numbers.pop(0),
        )


def test_the_contract_finds_paging_by_index() -> None:
    _Offset().test_resumes_after_every_batch()
    with pytest.raises(AssertionError, match="must name a record"):
        _Offset().test_a_record_that_leaves_the_window_hides_no_other()
    with pytest.raises(SkipTest, match="add_newer"):
        _Offset().test_newer_record_does_not_move_the_boundaries()


def test_a_batch_beyond_the_window_fails_the_contract() -> None:
    class Beyond(_Offset):
        def make(self, records: int) -> SourceCase:
            case = super().make(records)
            case.now = T0 - timedelta(days=1)
            return case

    with pytest.raises(AssertionError, match="move the cursor too far"):
        Beyond().test_high_stays_inside_the_window()


def test_a_typed_connector_matches_the_protocol() -> None:
    """mypy checks the assignments: a connector with its own settings class must be accepted."""
    connectors: list[Connector] = [RestSource, DatabaseSource, ObjectStorageSource]
    source: Source = OffsetSource([])
    assert connectors
    assert source
