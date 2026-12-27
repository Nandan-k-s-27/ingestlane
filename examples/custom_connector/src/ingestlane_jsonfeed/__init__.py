"""Reads a JSON Feed file (https://www.jsonfeed.org). It knows nothing about checkpoints, retries or files."""

import json
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, ClassVar, Literal

from ingestlane.config import Pipeline, SourceConfig
from ingestlane.errors import SourceError
from ingestlane.model import Batch, Bounds, Position


class JsonFeedConfig(SourceConfig):
    identity: ClassVar[tuple[str, ...]] = ("file",)

    type: Literal["jsonfeed"]
    file: Path
    batch_size: int = 100

    def check(self, pipeline: Pipeline[Any]) -> None:
        if pipeline.cursor_type != "timestamp":
            raise ValueError("a JSON Feed is ordered by date_published, so cursor.field must be a timestamp")


class JsonFeedSource:
    config_model = JsonFeedConfig

    def __init__(self, config: JsonFeedConfig) -> None:
        self._config = config

    @classmethod
    def create(cls, pipeline: Pipeline[Any]) -> "JsonFeedSource":
        return cls(pipeline.source)

    def close(self) -> None:
        pass

    def plan(self, bounds: Bounds, now: datetime) -> Bounds | None:
        return Bounds(bounds.lower, bounds.lower_inclusive, now)

    def read(self, bounds: Bounds, position: Position | None) -> Iterator[Batch]:
        """Page by (date, id), never by index: a new item at the top of the feed shifts every index."""
        after = tuple(position["after"]) if position else None
        items = sorted(self._entries(), key=lambda entry: entry[:2])
        todo = [
            entry
            for entry in items
            if not bounds.is_before(datetime.fromisoformat(entry[0]))
            and not bounds.is_after(datetime.fromisoformat(entry[0]))
            and (after is None or entry[:2] > after)
        ]
        for start in range(0, len(todo), self._config.batch_size):
            page = todo[start : start + self._config.batch_size]
            yield Batch([item for _, _, item in page], {"after": list(page[-1][:2])})

    def _entries(self) -> Iterator[tuple[str, str, dict[str, Any]]]:
        """An item without a date or an id has no place in the order, so it is a problem of the whole feed."""
        try:
            for item in json.loads(self._config.file.read_text(encoding="utf-8"))["items"]:
                published = datetime.fromisoformat(item["date_published"])
                if published.tzinfo is None:
                    raise ValueError(f"{item['date_published']!r} has no time zone")
                yield published.astimezone(UTC).isoformat(timespec="microseconds"), str(item["id"]), item
        except (OSError, ValueError, KeyError, TypeError, OverflowError, RecursionError) as exc:
            raise SourceError(f"{self._config.file} is not a JSON Feed: {type(exc).__name__}: {exc}") from exc
