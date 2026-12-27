"""The vocabulary shared by the runner and its plugins.

Everything a plugin must provide is a `Protocol`, so a connector never has to inherit from this package.
"""

from collections.abc import Iterator, Mapping, Sequence
from contextlib import AbstractContextManager
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Protocol

type Record = dict[str, Any]
type CursorValue = datetime | int
type Position = Mapping[str, Any]
"""Where to continue inside a window. Only the source understands it; it must survive a trip through JSON."""


@dataclass(frozen=True, slots=True)
class Malformed:
    """Input that could not even be read as a record, for example a broken line in a JSONL file."""

    raw: str
    reason: str


@dataclass(frozen=True, slots=True)
class Batch:
    records: Sequence[Record | Malformed]
    position: Position
    """Where to continue once this batch is safely written."""
    high: CursorValue | None = None
    """Highest cursor value, only for sources whose cursor is not a field of the record."""


@dataclass(frozen=True, slots=True)
class Bounds:
    """The slice of the source that one window covers. `upper` is always inclusive."""

    lower: CursorValue
    lower_inclusive: bool
    upper: CursorValue | None = None

    def is_before(self, value: CursorValue) -> bool:
        """True if an earlier window already covered `value`."""
        return value < self.lower or (value == self.lower and not self.lower_inclusive)  # type: ignore[operator]

    def is_after(self, value: CursorValue) -> bool:
        """True if `value` belongs to a later window."""
        return self.upper is not None and value > self.upper  # type: ignore[operator]


@dataclass(frozen=True, slots=True)
class Window:
    id: str
    bounds: Bounds
    opened_at: datetime


@dataclass(frozen=True, slots=True)
class WindowState:
    """Progress inside a window. Saved after every batch."""

    window: Window
    sequence: int = 0
    position: Position | None = None
    high: CursorValue | None = None
    rows: int = 0
    rejected: int = 0
    shape: str = ""
    """What the files of this window look like and where they are. Empty in a checkpoint of an older version."""


@dataclass(frozen=True, slots=True)
class PipelineState:
    fingerprint: str
    watermark: CursorValue | None = None
    window: WindowState | None = None


@dataclass(frozen=True, slots=True)
class Problem:
    column: str | None
    rule: str
    message: str


@dataclass(frozen=True, slots=True)
class Reject:
    index: int
    problems: tuple[Problem, ...]
    record: Record | Malformed


@dataclass(frozen=True, slots=True)
class OutputBatch:
    """What a destination receives. `batch_id` is the same every time this batch is replayed."""

    window: Window
    sequence: int
    rows: Sequence[tuple[Any, ...]]
    """Validated values, in the order of the configured columns."""
    rejects: Sequence[Reject] = field(default_factory=tuple)

    @property
    def batch_id(self) -> str:
        return f"{self.window.id}-{self.sequence:08d}"


class Source(Protocol):
    def plan(self, bounds: Bounds, now: datetime) -> Bounds | None:
        """Fix the upper bound of a new window, or return None when there is nothing to read."""
        ...

    def read(self, bounds: Bounds, position: Position | None) -> Iterator[Batch]:
        """Yield batches from `position`. The same position must always continue at the same record."""
        ...

    def close(self) -> None: ...


class Destination(Protocol):
    def rollback(self, window: Window, sequence: int) -> None:
        """Remove everything in `window` from batch `sequence` on. It was written but never checkpointed."""
        ...

    def write(self, batch: OutputBatch) -> None:
        """Store a batch durably. Writing the same `batch_id` again must replace it."""
        ...

    def commit(self, state: WindowState) -> None:
        """Mark a window complete. May be called again after a crash."""
        ...


class CheckpointStore(Protocol):
    def lock(self, pipeline: str) -> AbstractContextManager[None]:
        """Hold the pipeline exclusively, or raise PipelineLocked."""
        ...

    def load(self, pipeline: str) -> PipelineState | None: ...

    def save(self, pipeline: str, state: PipelineState) -> None: ...

    def delete(self, pipeline: str) -> bool: ...
