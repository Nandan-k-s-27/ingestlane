"""Helpers shared by the tests."""

import io
import json
from collections import Counter
from collections.abc import Callable, Iterator
from contextlib import AbstractContextManager
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import fsspec
import pyarrow.parquet as pq

from ingestlane.config import Pipeline, parse_pipeline
from ingestlane.model import (
    Batch,
    Bounds,
    CheckpointStore,
    Destination,
    OutputBatch,
    PipelineState,
    Position,
    Source,
    Window,
    WindowState,
)

NOW = datetime(2026, 12, 1, tzinfo=UTC)


def definition(**changes: Any) -> dict[str, Any]:
    """A valid REST definition. Keyword arguments replace top-level parts."""
    base: dict[str, Any] = {
        "name": "orders",
        "source": {"type": "rest", "base_url": "https://partner.example.com", "path": "/v1/orders"},
        "cursor": {"field": "updated_at", "initial": "2026-01-01T00:00:00Z"},
        "key": ["order_id"],
        "columns": {"order_id": "string", "amount": "decimal", "updated_at": "timestamp"},
        "destination": {"type": "object_storage", "url": "./landing"},
    }
    return base | changes


def pipeline(**changes: Any) -> Pipeline[Any]:
    return parse_pipeline(definition(**changes))


def _files(root: Path | str, pattern: str) -> Iterator[bytes]:
    filesystem, path = fsspec.core.url_to_fs(str(root))
    filesystem.invalidate_cache()  # fsspec remembers listings, and the pipeline has written since
    for name in sorted(filesystem.glob(f"{path}/{pattern}")):
        yield filesystem.cat_file(name)


def read_rows(root: Path | str) -> list[dict[str, Any]]:
    """Every record in the destination, whether its window is complete or not."""
    rows: list[dict[str, Any]] = []
    for data in _files(root, "ingest_window=*/*.parquet"):
        rows.extend(pq.ParquetFile(io.BytesIO(data)).read().to_pylist())
    return rows


def read_rejects(root: Path | str) -> list[dict[str, Any]]:
    return [json.loads(line) for data in _files(root, "_rejects/*/*.jsonl") for line in data.splitlines()]


def ids(root: Path | str, column: str = "order_id") -> Counter[Any]:
    return Counter(row[column] for row in read_rows(root))


class SimulatedCrash(BaseException):
    """Not an Exception, so no handler in the library can swallow it. Neither can one catch `kill -9`."""


class Faults:
    """Counts every step that touches the outside world and crashes at the chosen one."""

    def __init__(self, crash_at: int | None = None) -> None:
        self.crash_at, self.steps = crash_at, 0

    def step(self) -> None:
        self.steps += 1
        if self.steps == self.crash_at:
            raise SimulatedCrash

    def around[T](self, action: Callable[[], T]) -> T:
        self.step()  # crash just before the effect
        result = action()
        self.step()  # crash just after it, before anybody knows it worked
        return result


class CrashingSource:
    def __init__(self, inner: Source, faults: Faults) -> None:
        self._inner, self._faults = inner, faults

    def plan(self, bounds: Bounds, now: datetime) -> Bounds | None:
        return self._faults.around(lambda: self._inner.plan(bounds, now))

    def read(self, bounds: Bounds, position: Position | None) -> Iterator[Batch]:
        for batch in self._inner.read(bounds, position):
            self._faults.step()
            yield batch

    def close(self) -> None:
        self._inner.close()


class CrashingDestination:
    def __init__(self, inner: Destination, faults: Faults) -> None:
        self._inner, self._faults = inner, faults

    def rollback(self, window: Window, sequence: int) -> None:
        self._faults.around(lambda: self._inner.rollback(window, sequence))

    def write(self, batch: OutputBatch) -> None:
        self._faults.around(lambda: self._inner.write(batch))

    def commit(self, state: WindowState) -> None:
        self._faults.around(lambda: self._inner.commit(state))


class CrashingCheckpoints:
    def __init__(self, inner: CheckpointStore, faults: Faults) -> None:
        self._inner, self._faults = inner, faults

    def lock(self, pipeline: str) -> AbstractContextManager[None]:
        return self._inner.lock(pipeline)

    def load(self, pipeline: str) -> PipelineState | None:
        return self._inner.load(pipeline)

    def save(self, pipeline: str, state: PipelineState) -> None:
        self._faults.around(lambda: self._inner.save(pipeline, state))

    def delete(self, pipeline: str) -> bool:
        return self._inner.delete(pipeline)
