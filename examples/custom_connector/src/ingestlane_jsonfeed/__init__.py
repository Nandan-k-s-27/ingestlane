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
        items = sorted((self._key(item), item["id"], item) for item in self._items())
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

    def _key(self, item: dict[str, Any]) -> str:
        return datetime.fromisoformat(item["date_published"]).astimezone(UTC).isoformat(timespec="microseconds")

    def _items(self) -> list[dict[str, Any]]:
        try:
            items: list[dict[str, Any]] = json.loads(self._config.file.read_text(encoding="utf-8"))["items"]
        except (OSError, ValueError, KeyError) as exc:
            raise SourceError(f"{self._config.file} is not a JSON Feed: {exc}") from exc
        return items
