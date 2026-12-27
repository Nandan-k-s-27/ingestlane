from collections.abc import Iterator
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from ingestlane import run_pipeline
from ingestlane.checkpoints import MemoryCheckpoints
from ingestlane.destinations import ObjectStorageDestination
from ingestlane.errors import (
    CheckpointError,
    PipelineLocked,
    PositionExpired,
    RejectThresholdExceeded,
    SourceError,
)
from ingestlane.model import Batch, Bounds, Position
from ingestlane.runner import Runner, RunSummary
from tests.support import crash_after_saves, ids, pipeline, read_manifests, read_rejects, read_rows

T0 = datetime(2026, 1, 1, tzinfo=UTC)


def order(number: int, minute: int, **extra: Any) -> dict[str, Any]:
    return {"order_id": f"o{number}", "amount": 1, "updated_at": T0 + timedelta(minutes=minute)} | extra


class ListSource:
    """Serves a list in pages of two. `expired` makes saved positions unusable, as some APIs do."""

    def __init__(self, records: list[dict[str, Any]]) -> None:
        self.records, self.expired, self.bounds = records, False, list[Bounds]()

    def plan(self, bounds: Bounds, now: datetime) -> Bounds | None:
        return Bounds(bounds.lower, bounds.lower_inclusive, now)

    def read(self, bounds: Bounds, position: Position | None) -> Iterator[Batch]:
        self.bounds.append(bounds)
        if position is not None and self.expired:
            raise PositionExpired("too old")
        start = position["at"] if position else 0
        for at in range(start, len(self.records), 2):
            yield Batch(self.records[at : at + 2], {"at": at + 2})

    def close(self) -> None: ...


class Lab:
    def __init__(self, root: Path, records: list[dict[str, Any]], **changes: Any) -> None:
        self.root, self.source, self.store = root, ListSource(records), MemoryCheckpoints()
        self.pipeline = pipeline(**changes)
        self.now = T0 + timedelta(days=1)

    def run(self) -> RunSummary:
        self.now += timedelta(seconds=1)
        destination = ObjectStorageDestination(str(self.root), self.pipeline.columns)
        return Runner(self.pipeline, self.source, destination, self.store, lambda: self.now).run()


def overlap(value: str) -> dict[str, Any]:
    return {"field": "updated_at", "initial": "2026-01-01T00:00:00Z", "overlap": value}


def test_second_run_reads_only_what_is_new(tmp_path: Path) -> None:
    lab = Lab(tmp_path, [order(n, n) for n in range(5)])
    first = lab.run()
    assert (first.rows, first.windows, first.watermark) == (5, 1, T0 + timedelta(minutes=4))
    lab.source.records.append(order(5, 5))
    second = lab.run()
    assert (second.rows, second.already_delivered) == (1, 5)
    assert set(ids(tmp_path).values()) == {1}


def test_overlap_catches_a_late_record_and_repeats_the_rest(tmp_path: Path) -> None:
    lab = Lab(tmp_path, [order(1, 0), order(2, 30)], cursor=overlap("PT10M"))
    lab.run()
    lab.source.records.append(order(3, 25))
    lab.run()
    assert ids(tmp_path) == {"o1": 1, "o2": 2, "o3": 1}


def test_overlap_never_reaches_before_the_initial_value(tmp_path: Path) -> None:
    lab = Lab(tmp_path, [order(1, -5), order(2, 3)], cursor=overlap("PT10M"))
    lab.run()
    lab.run()
    assert lab.source.bounds[-1].lower == T0
    assert lab.source.bounds[-1].lower_inclusive
    assert "o1" not in ids(tmp_path)


def test_a_huge_overlap_does_not_overflow(tmp_path: Path) -> None:
    cursor = {"field": "updated_at", "initial": "0001-01-01T00:00:00Z", "overlap": "P999999D"}
    lab = Lab(tmp_path, [order(1, 0)], cursor=cursor)
    lab.run()
    assert lab.run().rows == 1


def test_a_record_from_the_future_waits_and_does_not_move_the_cursor(tmp_path: Path, logs: list[Any]) -> None:
    lab = Lab(tmp_path, [order(1, 1), order(2, 60 * 24 * 365 * 70)])
    summary = lab.run()
    assert (summary.rows, summary.deferred, summary.watermark) == (1, 1, T0 + timedelta(minutes=1))
    assert "records_newer_than_this_run" in [event["event"] for event in logs]
    lab.source.records.append(order(3, 2))
    assert lab.run().rows == 1


def test_an_expired_position_restarts_the_window_without_repeats(tmp_path: Path) -> None:
    lab = Lab(tmp_path, [order(n, n) for n in range(6)])
    with crash_after_saves(lab.store, 3):
        lab.run()
    assert sum(ids(tmp_path).values()) == 4
    lab.source.expired = True
    summary = lab.run()
    assert summary.resumed
    assert ids(tmp_path) == {f"o{n}": 1 for n in range(6)}


def test_mostly_invalid_batch_stops_before_the_checkpoint(tmp_path: Path) -> None:
    lab = Lab(tmp_path, [order(1, 1), order(2, 2, amount="?")], rejects={"max_fraction": 0.4, "min_records": 2})
    with pytest.raises(RejectThresholdExceeded, match=r"1 of 2 records .*amount: decimal"):
        lab.run()
    assert len(read_rejects(tmp_path)) == 1, "the reasons must be there to read"
    lab.source.records[1]["amount"] = 2
    lab.run()
    assert ids(tmp_path) == {"o1": 1, "o2": 1}
    assert read_rejects(tmp_path) == [], "the retry replaces the failed attempt"


def test_a_checkpoint_of_another_source_is_refused(tmp_path: Path) -> None:
    lab = Lab(tmp_path, [order(1, 1)])
    lab.run()
    lab.pipeline = pipeline(
        source={"type": "rest", "base_url": "https://partner.example.com", "path": "/v1/refunds"}
    )
    with pytest.raises(CheckpointError, match=r"different source.* cursor.initial to 2026-01-01T00:01:00\+00:00"):
        lab.run()


def test_only_one_run_at_a_time(tmp_path: Path) -> None:
    lab = Lab(tmp_path, [])
    with lab.store.lock("orders"), pytest.raises(PipelineLocked):
        lab.run()
    assert lab.run().rows == 0


def test_programming_errors_are_not_hidden(tmp_path: Path) -> None:
    lab = Lab(tmp_path, [])
    lab.source.records = None  # type: ignore[assignment]
    with pytest.raises(TypeError):
        lab.run()


def test_schema_drift_is_logged(tmp_path: Path, logs: list[Any]) -> None:
    record = order(1, 1, channel="web")
    del record["amount"]
    Lab(tmp_path, [record]).run()
    events = {event["event"]: event for event in logs}
    assert events["fields_not_in_definition"]["fields"] == ["channel"]
    assert events["columns_never_received"]["columns"] == ["amount"]


def test_a_window_that_starts_again_with_fewer_batches_leaves_nothing_behind(tmp_path: Path) -> None:
    lab = Lab(tmp_path, [order(n, n, amount="?" if n == 3 else 1) for n in range(8)])
    with crash_after_saves(lab.store, 5):
        lab.run()
    assert sum(ids(tmp_path).values()) == 7
    lab.source.expired = True
    del lab.source.records[2:]
    lab.run()
    assert ids(tmp_path) == {"o0": 1, "o1": 1}
    assert read_rejects(tmp_path) == []
    assert [(m["rows"], m["rejected"], len(m["files"])) for m in read_manifests(tmp_path)] == [(2, 0, 1)]


def test_the_newest_record_may_come_first(tmp_path: Path) -> None:
    lab = Lab(tmp_path, [order(n, 10 - n) for n in range(6)])
    assert lab.run().watermark == T0 + timedelta(minutes=10)
    assert lab.run().rows == 0


COLUMNS = {"order_id": "string", "amount": "decimal", "updated_at": "timestamp"}


@pytest.mark.parametrize(
    "changes",
    [
        {"columns": COLUMNS | {"note": "string"}},
        {"columns": COLUMNS | {"amount": "integer"}},
        {"columns": dict(reversed(COLUMNS.items()))},
        {"columns": COLUMNS | {"amount": {"type": "decimal", "path": "total"}}},
    ],
)
def test_one_window_never_mixes_two_definitions(tmp_path: Path, logs: list[Any], changes: dict[str, Any]) -> None:
    lab = Lab(tmp_path, [order(n, n, note="x", total=2) for n in range(6)])
    with crash_after_saves(lab.store, 3):
        lab.run()
    lab.pipeline = pipeline(**changes)
    lab.run()
    assert "definition_changed_restarting_window" in [event["event"] for event in logs]
    assert ids(tmp_path) == {f"o{n}": 1 for n in range(6)}
    rows = read_rows(tmp_path)
    assert len({tuple(row) for row in rows}) == 1, "all files have the same columns in the same order"
    assert len({row["amount"] for row in rows}) == 1
    assert [m["rows"] for m in read_manifests(tmp_path)] == [6]


def test_a_new_destination_gets_the_whole_window(tmp_path: Path) -> None:
    lab = Lab(tmp_path / "old", [order(n, n) for n in range(6)])
    with crash_after_saves(lab.store, 3):
        lab.run()
    lab.root = tmp_path / "new"
    lab.pipeline = pipeline(destination={"type": "object_storage", "url": "elsewhere"})
    lab.run()
    assert ids(tmp_path / "new") == {f"o{n}": 1 for n in range(6)}
    assert [(m["rows"], len(m["files"])) for m in read_manifests(tmp_path / "new")] == [(6, 3)]


def test_a_change_of_speed_or_an_older_checkpoint_does_not_restart_the_window(
    tmp_path: Path, logs: list[Any]
) -> None:
    lab = Lab(tmp_path, [order(n, n) for n in range(6)])
    with crash_after_saves(lab.store, 3):
        lab.run()
    state = lab.store.load("orders")
    assert state is not None
    assert state.window is not None
    lab.store.save("orders", replace(state, window=replace(state.window, shape="")))
    source = {"type": "rest", "base_url": "https://partner.example.com", "path": "/v1/orders"}
    lab.pipeline = pipeline(source=source | {"rate_limit": {"requests": 9}}, rejects={"min_records": 5})
    summary = lab.run()
    assert (summary.resumed, summary.rows) == (True, 2)
    assert "definition_changed_restarting_window" not in [event["event"] for event in logs]


def test_small_batches_do_not_hide_that_most_records_are_invalid(tmp_path: Path) -> None:
    broken = [order(n, n, amount="?" if n >= 10 else 1) for n in range(60)]
    lab = Lab(tmp_path, broken)
    with pytest.raises(RejectThresholdExceeded, match="12 of 22 records in the window up to batch"):
        lab.run()
    for record in lab.source.records:
        record["amount"] = 1
    lab.pipeline = pipeline(columns=COLUMNS | {"amount": "decimal(12,2)"})
    lab.run()
    assert ids(tmp_path) == {f"o{n}": 1 for n in range(60)}
    assert read_rejects(tmp_path) == []


def test_good_batches_are_not_stopped_for_the_bad_ones_before_them(tmp_path: Path) -> None:
    limit = {"max_fraction": 0.5, "min_records": 4}
    lab = Lab(tmp_path, [order(n, n, amount="?" if n < 3 else 1) for n in range(8)], rejects=limit)
    with pytest.raises(RejectThresholdExceeded):
        lab.run()
    lab.source.records[2]["amount"] = 1
    assert lab.run().rows == 6


def test_a_changed_schema_is_named_when_the_run_stops(tmp_path: Path, logs: list[Any]) -> None:
    lab = Lab(tmp_path, [{"id": f"o{n}", "updated_at": T0} for n in range(2)], rejects={"min_records": 2})
    with pytest.raises(RejectThresholdExceeded):
        lab.run()
    events = {event["event"]: event for event in logs}
    assert events["fields_not_in_definition"]["fields"] == ["id"]
    assert events["columns_never_received"]["columns"] == ["amount", "order_id"]


def test_a_connector_cannot_move_the_cursor_past_its_window(tmp_path: Path) -> None:
    lab = Lab(tmp_path, [])
    lab.source.read = lambda *_: iter([Batch([], {}, high=lab.now + timedelta(days=1))])  # type: ignore[method-assign]
    with pytest.raises(SourceError, match="after the end of the window"):
        lab.run()


def test_an_empty_store_of_your_own_is_used(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    class Sized(MemoryCheckpoints):
        def __len__(self) -> int:
            return len(self._states)

    monkeypatch.chdir(tmp_path)
    store = Sized()
    lab = Lab(tmp_path, [order(1, 1)])
    run_pipeline(lab.pipeline, source=lab.source, checkpoints=store, now=lab.now)
    assert len(store) == 1
    assert not (tmp_path / ".ingestlane").exists()


def test_a_repaired_source_is_not_stopped_by_what_was_rejected_before(tmp_path: Path) -> None:
    """The first 18 rejects are in the checkpoint when the run stops at 20 of 20."""
    lab = Lab(tmp_path, [order(n, n, amount="?") for n in range(100)])
    with pytest.raises(RejectThresholdExceeded, match=r"20 of 20 .*rejects.max_fraction"):
        lab.run()
    for n, record in enumerate(lab.source.records):
        record["amount"] = "?" if n % 20 == 19 else 1
    summary = lab.run()
    assert (summary.rows, summary.rejected) == (95, 5)
    assert len(ids(tmp_path)) == 95
    assert len(read_rejects(tmp_path)) == 5


def test_a_bad_batch_alone_does_not_throw_away_the_good_ones(tmp_path: Path) -> None:
    """Record 3 is invalid as well, but it is not why the run stops."""
    records = [order(n, n, amount="?" if n == 3 or n >= 200 else 1) for n in range(250)]
    lab, starts = Lab(tmp_path, []), list[int]()

    def read(bounds: Bounds, position: Position | None) -> Iterator[Batch]:
        starts.append(position["at"] if position else 0)
        for at in range(starts[-1], len(records), 50):
            yield Batch(records[at : at + 50], {"at": at + 50})

    lab.source.read = read  # type: ignore[method-assign]
    for _ in range(2):
        with pytest.raises(RejectThresholdExceeded, match="50 of 50 records in batch"):
            lab.run()
    for record in records[200:]:
        record["amount"] = 1
    lab.run()
    assert starts == [0, 200, 200, 0], "the last 0 is the next window"
    assert len(ids(tmp_path)) == 249


def test_an_integer_cursor_does_not_repeat_the_newest_record(tmp_path: Path) -> None:
    numbers = {"columns": {"order_id": "integer"}, "cursor": {"field": "order_id", "initial": 0}}
    lab = Lab(tmp_path, [{"order_id": n} for n in range(5)], **numbers)
    lab.source.plan = lambda bounds, now: bounds  # type: ignore[method-assign]
    assert lab.run().rows == 5
    assert lab.run().rows == 0


def test_the_source_is_closed_when_a_run_stops(tmp_path: Path) -> None:
    """A generator may hold an open file."""
    lab, closed = Lab(tmp_path, [], rejects={"min_records": 1}), []

    def read(*_: Any) -> Iterator[Batch]:
        try:
            yield Batch([order(1, 1, amount="?")], {})
        finally:
            closed.append(True)

    batches = read()
    lab.source.read = lambda *_: batches  # type: ignore[method-assign]
    with pytest.raises(RejectThresholdExceeded):
        lab.run()
    assert closed == [True]
