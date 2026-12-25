from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from ingestlane.checkpoints import MemoryCheckpoints
from ingestlane.destinations import ObjectStorageDestination
from ingestlane.errors import CheckpointError, PipelineLocked, PositionExpired, RejectThresholdExceeded
from ingestlane.model import Batch, Bounds, Position
from ingestlane.runner import Runner, RunSummary
from tests.support import ids, pipeline, read_rejects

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
    real_save, saves = lab.store.save, []

    def crash_on_third_save(name: str, state: Any) -> None:
        saves.append(state)
        real_save(name, state)
        if len(saves) == 3:
            raise KeyboardInterrupt

    lab.store.save = crash_on_third_save  # type: ignore[method-assign, assignment]
    with pytest.raises(KeyboardInterrupt):
        lab.run()
    assert sum(ids(tmp_path).values()) == 4
    lab.store.save = real_save  # type: ignore[method-assign]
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
    with pytest.raises(CheckpointError, match="different source"):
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
