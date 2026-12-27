"""The loop that makes a run safe to kill at any moment.

    1. Save the window, with a fixed upper bound, before reading anything.
    2. Write a batch.
    3. Save the checkpoint.

A crash between 2 and 3 leaves a batch the checkpoint does not know about. The next run removes it and reads it
again. Nothing is lost because the checkpoint never runs ahead of the data, and nothing is repeated because a
batch is identified by its place in the window, not by what happens to be in it.
"""

import hashlib
import json
from collections.abc import Callable
from dataclasses import asdict, dataclass, replace
from datetime import UTC, datetime, timedelta
from time import monotonic
from typing import Any

import structlog

from ingestlane.config import Pipeline, RejectPolicy
from ingestlane.errors import CheckpointError, PositionExpired, RejectThresholdExceeded, SourceError
from ingestlane.model import (
    Bounds,
    CheckpointStore,
    CursorValue,
    Destination,
    OutputBatch,
    PipelineState,
    Source,
    Window,
    WindowState,
)
from ingestlane.validation import Validator

log = structlog.get_logger("ingestlane")


def utc_now() -> datetime:
    return datetime.now(UTC)


@dataclass(slots=True)
class RunSummary:
    pipeline: str
    resumed: bool = False
    windows: int = 0
    batches: int = 0
    rows: int = 0
    rejected: int = 0
    already_delivered: int = 0
    """Read again from the source, but covered by an earlier window."""
    deferred: int = 0
    """Newer than this run's upper bound. The next run delivers them."""
    watermark: CursorValue | None = None
    seconds: float = 0.0

    def as_dict(self) -> dict[str, Any]:
        body = asdict(self)
        if isinstance(self.watermark, datetime):
            body["watermark"] = self.watermark.isoformat()
        body["seconds"] = round(self.seconds, 3)
        return body


def fingerprint(pipeline: Pipeline[Any]) -> str:
    """Identify the data a checkpoint belongs to. Speed settings such as batch size are left out on purpose.

    A connector that does not say which settings matter gets all of them: better one refusal too many than a
    checkpoint that skips data.
    """
    source = pipeline.source.model_dump(mode="json")
    identity = getattr(pipeline.source, "identity", None)
    cursor = pipeline.cursor.field
    path = pipeline.columns[cursor].path if cursor else None
    parts = {
        "type": pipeline.source.type,
        "source": source if identity is None else {name: source[name] for name in identity},
        "cursor": [cursor, pipeline.cursor_type, *([path] if path and path != cursor else [])],
        "key": pipeline.key,
    }
    return hashlib.sha256(json.dumps(parts, sort_keys=True).encode()).hexdigest()[:16]


def shape(pipeline: Pipeline[Any]) -> str:
    """Identify what the files of one window have in common: the columns, their order and the folder."""
    columns = pipeline.model_dump(mode="json")["columns"]
    parts = [list(columns.items()), pipeline.destination.url]
    return hashlib.sha256(json.dumps(parts, sort_keys=True).encode()).hexdigest()[:16]


class Runner:
    def __init__(
        self,
        pipeline: Pipeline[Any],
        source: Source,
        destination: Destination,
        checkpoints: CheckpointStore,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._name = pipeline.name
        self._fingerprint, self._shape = fingerprint(pipeline), shape(pipeline)
        self._initial = pipeline.initial_cursor
        self._overlap: timedelta = pipeline.cursor.overlap
        self._policy: RejectPolicy = pipeline.rejects
        self._validator = Validator(pipeline.columns, pipeline.cursor.field, pipeline.key)
        self._source, self._destination, self._checkpoints = source, destination, checkpoints
        self._clock = clock
        self._log = log.bind(pipeline=pipeline.name)

    def run(self) -> RunSummary:
        started = monotonic()
        summary = RunSummary(self._name)
        with self._checkpoints.lock(self._name):
            state = self._load()
            try:
                if state.window is not None:
                    summary.resumed = True
                    self._log.info("resuming", window=state.window.window.id, batches_done=state.window.sequence)
                    state = self._finish(self._same_shape(state, state.window), summary)
                if (opened := self._open(state)) is not None:
                    state = self._finish(opened, summary)
                else:
                    self._log.info("nothing_new")
            except RejectThresholdExceeded:
                self._report_schema_drift(summary, stopped=True)  # the most likely reason
                raise
        self._report_schema_drift(summary)
        summary.watermark = state.watermark
        summary.seconds = monotonic() - started
        return summary

    def _load(self) -> PipelineState:
        state = self._checkpoints.load(self._name)
        if state is None:
            self._log.info("first_run", starting_from=str(self._initial))
            return PipelineState(self._fingerprint)
        if state.fingerprint != self._fingerprint:
            message = (
                f"the checkpoint of {self._name} was made for a different source, cursor or key. "
                f"Give the pipeline a new name, or run: ingestlane state {self._name} --reset"
            )
            if state.watermark is not None:
                message += f". To go on from where it was, first set cursor.initial to {_text(state.watermark)}"
            raise CheckpointError(message)
        return state

    def _same_shape(self, state: PipelineState, progress: WindowState) -> PipelineState:
        """One window must not hold files with different columns, or be split between two folders."""
        if progress.shape == self._shape:
            return state
        if progress.shape:
            self._log.warning(
                "definition_changed_restarting_window", window=progress.window.id, batches=progress.sequence
            )
            progress = WindowState(progress.window)
        state = replace(state, window=replace(progress, shape=self._shape))
        self._checkpoints.save(self._name, state)
        return state

    def _open(self, state: PipelineState) -> PipelineState | None:
        """Start a window and save it first, so a restart uses the same upper bound."""
        now = self._clock()
        bounds = self._next_bounds(state.watermark)
        planned = self._source.plan(bounds, now)
        if planned is None:
            return None
        digest = hashlib.sha256(f"{self._name}|{planned}".encode()).hexdigest()[:8]
        window = Window(f"{now.astimezone(UTC):%Y%m%dT%H%M%S%fZ}-{digest}", planned, now)
        opened = replace(state, window=WindowState(window, shape=self._shape))
        self._checkpoints.save(self._name, opened)
        self._log.info("window_opened", window=window.id, lower=str(planned.lower), upper=str(planned.upper))
        return opened

    def _next_bounds(self, watermark: CursorValue | None) -> Bounds:
        if watermark is None:
            return Bounds(self._initial, lower_inclusive=True)
        if not isinstance(watermark, datetime) or not isinstance(self._initial, datetime):
            return Bounds(watermark, lower_inclusive=False)
        room = watermark - datetime.min.replace(tzinfo=UTC)
        lower = watermark - min(self._overlap, room)
        if lower < self._initial <= watermark:  # the overlap must not reach data the user excluded
            return Bounds(self._initial, lower_inclusive=True)
        return Bounds(lower, lower_inclusive=False)

    def _finish(self, state: PipelineState, summary: RunSummary) -> PipelineState:
        try:
            state = self._drain(state, summary)
        except PositionExpired as exc:
            if state.window is None or state.window.position is None:
                raise
            # Rolling back to batch 0 removes this window's earlier batches, so reading it again repeats nothing.
            self._log.warning("position_expired_restarting_window", reason=str(exc))
            state = replace(state, window=WindowState(state.window.window, shape=self._shape))
            self._checkpoints.save(self._name, state)
            state = self._drain(state, summary)
        return self._complete(state, summary)

    def _drain(self, state: PipelineState, summary: RunSummary) -> PipelineState:
        progress = _in_flight(state)
        self._destination.rollback(progress.window, progress.sequence)
        batches = self._source.read(progress.window.bounds, progress.position)
        try:
            for batch in batches:
                if batch.high is not None and progress.window.bounds.is_after(batch.high):
                    # The watermark would move past records that no window has covered.
                    raise SourceError(
                        f"the connector returned a batch up to {_text(batch.high)}, after the end of the window"
                    )
                checked = self._validator.check(batch.records, progress.window.bounds)
                output = OutputBatch(progress.window, progress.sequence, checked.rows, checked.rejects)
                self._destination.write(output)
                try:
                    self._enforce_reject_limit(output, progress)
                except RejectThresholdExceeded:
                    alone = self._too_many(len(output.rejects), len(output.rejects) + len(output.rows))
                    if progress.rejected and not alone:
                        # Earlier batches of this window were part of the problem. Read them again as well, or a
                        # repaired source would be stopped by what they left behind.
                        again = WindowState(progress.window, shape=self._shape)
                        self._checkpoints.save(self._name, replace(state, window=again))
                    raise

                progress = replace(
                    progress,
                    sequence=progress.sequence + 1,
                    position=batch.position,
                    high=_highest(progress.high, batch.high, checked.high),
                    rows=progress.rows + len(checked.rows),
                    rejected=progress.rejected + len(checked.rejects),
                )
                state = replace(state, window=progress)
                self._checkpoints.save(self._name, state)

                summary.batches += 1
                summary.rows += len(checked.rows)
                summary.rejected += len(checked.rejects)
                summary.already_delivered += checked.before
                summary.deferred += checked.after
                self._log.info(
                    "batch_written",
                    batch=output.batch_id,
                    rows=len(checked.rows),
                    rejected=len(checked.rejects),
                )
        finally:
            if callable(close := getattr(batches, "close", None)):
                close()  # a generator may hold an open file
        return state

    def _enforce_reject_limit(self, output: OutputBatch, before: WindowState) -> None:
        """Runs after the rejects file is written and before the checkpoint, so the reasons are there to read.

        Small batches are too short to judge alone, so the window up to here is looked at as well.
        """
        rejected, total, where = len(output.rejects), len(output.rejects) + len(output.rows), "batch"
        if rejected and not self._too_many(rejected, total):
            rejected, total = rejected + before.rejected, total + before.rejected + before.rows
            where = "the window up to batch"
        if self._too_many(rejected, total):
            rules = sorted({f"{p.column or 'record'}: {p.rule}" for r in output.rejects for p in r.problems})
            raise RejectThresholdExceeded(
                f"{rejected} of {total} records in {where} {output.batch_id} are invalid "
                f"({', '.join(rules[:5])}). "
                "See the rejects file, fix the definition or the source, and run again: these records are read "
                "again. If they are expected, change rejects.max_fraction or rejects.min_records"
            )

    def _too_many(self, rejected: int, total: int) -> bool:
        return total >= self._policy.min_records and rejected / total > self._policy.max_fraction

    def _complete(self, state: PipelineState, summary: RunSummary) -> PipelineState:
        progress = _in_flight(state)
        self._destination.commit(progress)
        # Move to the highest value that was really seen, not to the upper bound: a record between the two may
        # still be on its way.
        done = replace(state, watermark=_highest(state.watermark, progress.high), window=None)
        self._checkpoints.save(self._name, done)
        summary.windows += 1
        self._log.info(
            "window_complete", window=progress.window.id, rows=progress.rows, rejected=progress.rejected,
            watermark=str(done.watermark),
        )  # fmt: skip
        return done

    def _report_schema_drift(self, summary: RunSummary, stopped: bool = False) -> None:
        if self._validator.unexpected:
            names = sorted(self._validator.unexpected)
            self._log.warning("fields_not_in_definition", count=len(names), fields=names[:20])
        if (stopped or summary.rows + summary.rejected) and self._validator.never_seen:
            self._log.warning("columns_never_received", columns=sorted(self._validator.never_seen))
        if summary.deferred:
            self._log.warning("records_newer_than_this_run", count=summary.deferred)


def _in_flight(state: PipelineState) -> WindowState:
    if state.window is None:  # pragma: no cover - a bug in this module
        raise RuntimeError("no window is open")
    return state.window


def _text(value: CursorValue | None) -> str:
    return value.isoformat() if isinstance(value, datetime) else str(value)


def _highest(*values: CursorValue | None) -> CursorValue | None:
    present = [value for value in values if value is not None]
    return max(present) if present else None
