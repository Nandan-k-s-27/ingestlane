"""The promise of the library: for any data, any batch size and any crash points, the output is the input, once."""

import os
from collections import Counter
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest
import sqlalchemy as sa
from fsspec.implementations.memory import MemoryFileSystem
from hypothesis import given
from hypothesis import strategies as st

from ingestlane.checkpoints import MemoryCheckpoints, SqliteCheckpoints
from ingestlane.config import Pipeline, SecretRef
from ingestlane.destinations import ObjectStorageDestination
from ingestlane.model import CheckpointStore
from ingestlane.runner import Runner
from ingestlane.sources.database import DatabaseConfig, DatabaseSource
from tests.support import (
    CrashingCheckpoints,
    CrashingDestination,
    CrashingSource,
    Faults,
    SimulatedCrash,
    data_files,
    ids,
    pipeline,
    read_manifests,
    read_rejects,
)

START = datetime(2026, 1, 1, tzinfo=UTC)


class Table:
    """A real SQLite table, read by the real connector."""

    def __init__(self, batch_size: int, folder: Path | None = None) -> None:
        """Without a folder everything stays in memory, which leaves time for many more examples."""
        name = uuid4().hex
        if folder is None:
            self.url = f"sqlite:///file:/{name}?vfs=memdb&uri=true"
            self.root = f"memory://{name}"
        else:
            self.url = f"sqlite:///{(folder / 'source.db').as_posix()}"
            self.root = str(folder / "landing")
        self.now = START + timedelta(days=30)
        self.engine = sa.create_engine(self.url)
        self._keep_alive = self.engine.connect()  # a shared in-memory database lives as long as one connection
        self.table = sa.Table(
            "orders",
            sa.MetaData(),
            sa.Column("order_id", sa.Integer, primary_key=True),
            sa.Column("amount", sa.String),
            sa.Column("updated_at", sa.DateTime, nullable=False),
        )
        self.table.metadata.create_all(self.engine)
        self.pipeline: Pipeline[Any] = pipeline(
            source={
                "type": "database",
                "dsn": {"env": "PROPERTY_DSN"},
                "table": "orders",
                "batch_size": batch_size,
            },
            columns={"order_id": "integer", "amount": "decimal", "updated_at": "timestamp"},
            rejects={"max_fraction": 1},
        )

    def close(self) -> None:
        self._keep_alive.close()
        self.engine.dispose()
        if self.root.startswith("memory://"):
            MemoryFileSystem.store.clear()
            MemoryFileSystem.pseudo_dirs[:] = [""]

    def insert(self, rows: list[tuple[int, int, bool]]) -> None:
        values = [
            {
                "order_id": number,
                "amount": "1.50" if valid else "broken",
                "updated_at": (START + timedelta(seconds=second)).replace(tzinfo=None),
            }
            for number, second, valid in rows
        ]
        if values:
            with self.engine.begin() as connection:
                connection.execute(self.table.insert(), values)

    def remove(self, count: int) -> None:
        """Take the oldest rows out of the window, as an update of them would."""
        with self.engine.begin() as connection:
            connection.execute(
                sa.text(
                    "UPDATE orders SET updated_at = '2026-06-01 00:00:00.000000' WHERE order_id IN "
                    "(SELECT order_id FROM orders ORDER BY updated_at, order_id LIMIT :count)"
                ),
                {"count": count},
            )

    def run(self, store: CheckpointStore, faults: Faults) -> None:
        os.environ["PROPERTY_DSN"] = self.url
        config = self.pipeline.source
        assert isinstance(config, DatabaseConfig)
        assert isinstance(config.dsn, SecretRef)
        source = DatabaseSource.create(self.pipeline)
        try:
            Runner(
                self.pipeline,
                CrashingSource(source, faults),
                CrashingDestination(ObjectStorageDestination(self.root, self.pipeline.columns), faults),
                CrashingCheckpoints(store, faults),
                clock=lambda: self.now,
            ).run()
        finally:
            source.close()

    def assert_exactly_once(self, rows: list[tuple[int, int, bool]]) -> None:
        assert ids(self.root) == Counter(number for number, _, valid in rows if valid)
        rejected = Counter(int(line["record"]["order_id"]) for line in read_rejects(self.root))
        assert rejected == Counter(number for number, _, valid in rows if not valid)
        self.assert_manifests_match()

    def assert_manifests_match(self) -> None:
        """A reader that starts from the manifests sees every file of the finished windows, once."""
        files, manifests = data_files(self.root), read_manifests(self.root)
        assert Counter(name for body in manifests for name in body["files"]) == Counter(files.keys())
        for body in manifests:
            assert body["rows"] == sum(files[name] for name in body["files"])
            assert body["lower"] <= body["upper"]
        assert sum(body["rejected"] for body in manifests) == len(read_rejects(self.root))


# Few distinct seconds, so many records share a timestamp and ties fall on batch boundaries.
row_lists = st.lists(st.tuples(st.integers(0, 6), st.booleans()), max_size=25).map(
    lambda values: [(number, second, valid) for number, (second, valid) in enumerate(values)]
)


@given(rows=row_lists, batch_size=st.integers(1, 9), crashes=st.lists(st.integers(1, 40), max_size=4))
def test_any_crash_points(rows: list[tuple[int, int, bool]], batch_size: int, crashes: list[int]) -> None:
    table, store = Table(batch_size), MemoryCheckpoints()
    table.insert(rows)
    for crash_at in crashes:
        try:
            table.run(store, Faults(crash_at))
        except SimulatedCrash:
            continue
    table.run(store, Faults())
    table.run(store, Faults())  # a run with nothing new adds nothing
    table.assert_exactly_once(rows)
    table.close()


@given(
    chunks=st.lists(row_lists, min_size=2, max_size=4),
    batch_size=st.integers(1, 9),
    crash_at=st.integers(1, 30),
)
def test_rows_arriving_between_crashes(
    chunks: list[list[tuple[int, int, bool]]], batch_size: int, crash_at: int
) -> None:
    """New rows appear while a window is half finished. They must not disturb it, and must not be missed."""
    table, store = Table(batch_size), MemoryCheckpoints()
    everything: list[tuple[int, int, bool]] = []
    for step, chunk in enumerate(chunks):
        fresh = [(step * 100 + n, step * 10 + second, valid) for n, second, valid in chunk]
        table.insert(fresh)
        everything += fresh
        try:
            table.run(store, Faults(crash_at))
        except SimulatedCrash:
            continue
    table.run(store, Faults())
    table.assert_exactly_once(everything)
    table.close()


@given(rows=row_lists, batch_size=st.integers(1, 5), crash_at=st.integers(3, 30), leaving=st.integers(1, 12))
def test_rows_that_leave_an_unfinished_window(
    rows: list[tuple[int, int, bool]], batch_size: int, crash_at: int, leaving: int
) -> None:
    """The replay is shorter than the first attempt. Nothing of the first attempt may stay, and the manifest must
    match the files."""
    table, store = Table(batch_size), MemoryCheckpoints()
    table.insert(rows)
    try:
        table.run(store, Faults(crash_at))
    except SimulatedCrash:
        table.remove(leaving)
        table.now += timedelta(days=365)  # the moved rows belong to a later window
    table.run(store, Faults())
    table.run(store, Faults())
    delivered = ids(table.root) + Counter(int(x["record"]["order_id"]) for x in read_rejects(table.root))
    assert set(delivered) == {number for number, _, _ in rows}
    assert all(count <= 2 for count in delivered.values()), "at most the old and the new version"
    table.assert_manifests_match()
    table.close()


@given(
    chunks=st.lists(row_lists, min_size=2, max_size=4),
    batch_size=st.integers(1, 9),
    overlap=st.integers(1, 8),
)
def test_late_rows_within_the_overlap(
    chunks: list[list[tuple[int, int, bool]]], batch_size: int, overlap: int
) -> None:
    """Rows arrive at, below and above the watermark. Those inside the overlap are found, the others are not."""
    table, store = Table(batch_size), MemoryCheckpoints()
    cursor = table.pipeline.cursor.model_copy(update={"overlap": timedelta(seconds=overlap)})
    table.pipeline = table.pipeline.model_copy(update={"cursor": cursor})
    expected: set[int] = set()
    missed: set[int] = set()
    newest: int | None = None
    for step, chunk in enumerate(chunks):
        fresh = [(step * 100 + number, step * 3 + second, True) for number, second, _ in chunk]
        table.insert(fresh)
        for number, second, _ in fresh:
            late = newest is not None and newest - overlap >= 0 and second <= newest - overlap
            (missed if late else expected).add(number)
        table.run(store, Faults())
        seconds = [second for _, second, _ in fresh] + ([] if newest is None else [newest])
        newest = max(seconds) if seconds else None
    delivered = ids(table.root)
    assert set(delivered) == expected
    assert not missed & set(delivered)
    table.close()


@pytest.mark.parametrize("shard", range(4))
def test_every_single_step(tmp_path: Path, shard: int) -> None:
    """No sampling: crash once at each step a run has, with the durable checkpoint store.

    Four shards take every fourth step each, so they can run in parallel.
    """
    rows = [(number, number // 3, number % 5 != 4) for number in range(12)]
    crash_at, crashed = 1 + shard, True
    while crashed:
        folder = tmp_path / str(crash_at)
        folder.mkdir()
        table, store = Table(4, folder), SqliteCheckpoints(folder / "state")
        table.insert(rows)
        try:
            table.run(store, Faults(crash_at))
            crashed = False
        except SimulatedCrash:
            table.run(store, Faults())
        table.assert_exactly_once(rows)
        table.close()
        crash_at += 4
    assert crash_at > 20, "the run has fewer steps than expected, so the faults are not wired in"
