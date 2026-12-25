"""Checkpoints in memory, for tests and one-off runs."""

from collections.abc import Iterator
from contextlib import contextmanager

from ingestlane.checkpoints.serialize import dumps, loads
from ingestlane.errors import PipelineLocked
from ingestlane.model import PipelineState


class MemoryCheckpoints:
    """Stores text rather than objects, so a position that would not survive JSON fails in tests too."""

    def __init__(self) -> None:
        self._states: dict[str, str] = {}
        self._locked: set[str] = set()

    @contextmanager
    def lock(self, pipeline: str) -> Iterator[None]:
        if pipeline in self._locked:
            raise PipelineLocked(f"pipeline {pipeline} is already running")
        self._locked.add(pipeline)
        try:
            yield
        finally:
            self._locked.discard(pipeline)

    def load(self, pipeline: str) -> PipelineState | None:
        text = self._states.get(pipeline)
        return None if text is None else loads(text)

    def save(self, pipeline: str, state: PipelineState) -> None:
        self._states[pipeline] = dumps(state)

    def delete(self, pipeline: str) -> bool:
        return self._states.pop(pipeline, None) is not None
