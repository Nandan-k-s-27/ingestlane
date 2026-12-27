"""The REST connector against real GitHub responses, recorded once and replayed without a network.

Record again:  uv run pytest tests/unit/test_recorded_api.py --record
"""

import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
import vcr

from ingestlane import load_pipeline, run_pipeline
from ingestlane.checkpoints import MemoryCheckpoints
from tests.support import read_rejects, read_rows

CASSETTES = Path(__file__).parents[1] / "cassettes"
KEEP_FIELDS = ("number", "title", "state", "comments", "updated_at")
KEEP_HEADERS = ("content-type", "link")


def _shrink(response: dict[str, Any]) -> dict[str, Any]:
    """Store only what the test needs, and nobody's name."""
    issues = json.loads(response["body"]["string"])
    kept = [{name: issue[name] for name in KEEP_FIELDS} | {"user": {"login": "someone"}} for issue in issues]
    headers = {name: value for name, value in response["headers"].items() if name.lower() in KEEP_HEADERS}
    return response | {"body": {"string": json.dumps(kept).encode()}, "headers": headers}


def test_github_issues(
    tmp_path: Path, pytestconfig: pytest.Config, monkeypatch: pytest.MonkeyPatch, logs: list[Any]
) -> None:
    recorder = vcr.VCR(
        cassette_library_dir=str(CASSETTES),
        record_mode="all" if pytestconfig.getoption("--record") else "none",
        filter_headers=["authorization", "user-agent"],
        decode_compressed_response=True,
        before_record_response=_shrink,
    )
    monkeypatch.chdir(tmp_path)
    pipeline = load_pipeline(Path(__file__).parents[2] / "examples" / "github_issues.yml")
    with recorder.use_cassette("github_issues.yaml") as cassette:
        summary = run_pipeline(pipeline, checkpoints=MemoryCheckpoints(), now=datetime(2026, 12, 23, tzinfo=UTC))
    assert cassette.play_count == len(cassette) > 1, "every recorded page must be asked for"
    rows = read_rows("landing/github_issues")
    assert summary.rows == len(rows) == len({row["number"] for row in rows})
    assert summary.watermark == max(row["updated_at"] for row in rows)
    assert all(row["author"] for row in rows)
    assert read_rejects("landing/github_issues") == []
