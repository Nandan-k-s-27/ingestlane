import json
from datetime import UTC, datetime
from pathlib import Path

import pytest
from ingestlane_jsonfeed import JsonFeedConfig, JsonFeedSource

from ingestlane import parse_pipeline, run_pipeline
from ingestlane.checkpoints import MemoryCheckpoints
from ingestlane.errors import ConfigError, SourceError
from ingestlane.model import Bounds
from ingestlane.testing import SourceCase, SourceContract


def write(path: Path, numbers: list[int]) -> None:
    items = [{"id": f"i{n:03d}", "date_published": f"2026-01-01T00:{n // 2:02d}:00Z"} for n in numbers]
    path.write_text(json.dumps({"items": items}))


class TestJsonFeed(SourceContract):
    @pytest.fixture(autouse=True)
    def _file(self, tmp_path: Path) -> None:
        self.file = tmp_path / "feed.json"

    def make(self, records: int) -> SourceCase:
        write(self.file, list(range(records)))
        config = JsonFeedConfig(type="jsonfeed", file=self.file, batch_size=3)
        return SourceCase(
            open=lambda: JsonFeedSource(config),
            bounds=Bounds(datetime(2026, 1, 1, tzinfo=UTC), lower_inclusive=True),
            now=datetime(2026, 2, 1, tzinfo=UTC),
            identify=lambda record: record["id"],
            add_newer=lambda: write(self.file, [50, *range(records)]),
            move_first=lambda: write(self.file, list(range(1, records))),
        )


@pytest.mark.parametrize(
    "item",
    [
        {"id": "a"},
        {"date_published": "2026-01-01T00:00:00Z"},
        {"id": "a", "date_published": None},
        {"id": "a", "date_published": "2026-01-01T00:00:00"},
        {"id": "a", "date_published": "0001-01-01T00:00:00+14:00"},
        "text",
    ],
)
def test_a_broken_item_is_one_clear_error(tmp_path: Path, item: object) -> None:
    (tmp_path / "feed.json").write_text(json.dumps({"items": [item]}))
    source = JsonFeedSource(JsonFeedConfig(type="jsonfeed", file=tmp_path / "feed.json"))
    with pytest.raises(SourceError, match="is not a JSON Feed"):
        list(source.read(Bounds(datetime(2026, 1, 1, tzinfo=UTC), lower_inclusive=True), None))


def test_it_is_found_by_its_name(tmp_path: Path) -> None:
    write(tmp_path / "feed.json", [1, 2, 3])
    definition = {
        "name": "feed",
        "source": {"type": "jsonfeed", "file": str(tmp_path / "feed.json")},
        "cursor": {"field": "date_published", "initial": "2026-01-01T00:00:00Z"},
        "columns": {"id": "string", "date_published": "timestamp"},
        "destination": {"type": "object_storage", "url": str(tmp_path / "out")},
    }
    assert run_pipeline(parse_pipeline(definition), checkpoints=MemoryCheckpoints()).rows == 3
    numbers = {"cursor": {"field": "n", "initial": 0}, "columns": {"id": "string", "n": "integer"}}
    with pytest.raises(ConfigError, match="must be a timestamp"):
        parse_pipeline(definition | numbers)
