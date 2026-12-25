"""Checks every connector must pass. Import this in the tests of your own connector.

class TestMySource(SourceContract):
    def make(self, records: int) -> SourceCase: ...
"""

import json
from abc import ABC, abstractmethod
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from ingestlane.model import Batch, Bounds, Malformed, Position, Source


@dataclass
class SourceCase:
    open: Callable[[], Source]
    """A new source object over the same data, like a restarted process."""
    bounds: Bounds
    """Covers all the data. `upper` is left out; `plan` must fill it in."""
    now: datetime
    identify: Callable[[dict[str, Any]], object]
    """The unique value of a record."""
    add_newer: Callable[[], None] | None = None
    """Add a record after the window was planned, if the source allows it."""


class SourceContract(ABC):
    @abstractmethod
    def make(self, records: int) -> SourceCase:
        """Prepare a source holding exactly this many records, in more than one batch if there are ten."""

    def _read(self, case: SourceCase, bounds: Bounds, position: Position | None = None) -> list[Batch]:
        source = case.open()
        try:
            return list(source.read(bounds, position))
        finally:
            source.close()

    def _plan(self, case: SourceCase) -> Bounds:
        source = case.open()
        try:
            planned = source.plan(case.bounds, case.now)
        finally:
            source.close()
        assert planned is not None, "plan found nothing to read"
        return planned

    def _ids(self, case: SourceCase, batches: list[Batch]) -> list[object]:
        return [case.identify(r) for batch in batches for r in batch.records if not isinstance(r, Malformed)]

    def test_reads_every_record_once(self) -> None:
        case = self.make(10)
        ids = self._ids(case, self._read(case, self._plan(case)))
        assert len(ids) == 10
        assert len(set(ids)) == 10

    def test_uses_more_than_one_batch(self) -> None:
        case = self.make(10)
        assert len(self._read(case, self._plan(case))) > 1, "the other checks prove nothing with a single batch"

    def test_batches_are_cut_in_the_same_places(self) -> None:
        case = self.make(10)
        bounds = self._plan(case)
        first, second = self._read(case, bounds), self._read(case, bounds)
        assert [self._ids(case, [b]) for b in first] == [self._ids(case, [b]) for b in second]
        assert [b.position for b in first] == [b.position for b in second]

    def test_resumes_after_every_batch(self) -> None:
        case = self.make(10)
        bounds = self._plan(case)
        whole = self._read(case, bounds)
        for done in range(1, len(whole) + 1):
            saved = json.loads(json.dumps(dict(whole[done - 1].position)))
            rest = self._read(case, bounds, saved)
            assert self._ids(case, whole[:done]) + self._ids(case, rest) == self._ids(case, whole)

    def test_empty_source(self) -> None:
        case = self.make(0)
        source = case.open()
        try:
            planned = source.plan(case.bounds, case.now)
            batches = [] if planned is None else list(source.read(planned, None))
        finally:
            source.close()
        assert self._ids(case, batches) == []

    def test_newer_record_does_not_move_the_boundaries(self) -> None:
        case = self.make(10)
        if case.add_newer is None:
            return
        bounds = self._plan(case)
        before = self._read(case, bounds)
        case.add_newer()
        after = self._read(case, bounds)
        assert [self._ids(case, [b]) for b in after][: len(before) - 1] == [self._ids(case, [b]) for b in before][
            :-1
        ]
