"""The command line, including a process that is really killed."""

import json
import subprocess
import sys
import time
from collections import Counter
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
import structlog

from examples.demo_api.server import TOKEN, make_orders, running
from ingestlane.checkpoints import SqliteCheckpoints
from ingestlane.cli import main
from ingestlane.model import Bounds, PipelineState, Window, WindowState
from tests.support import ids, read_rejects

T0 = datetime(2026, 1, 1, tzinfo=UTC)
DEFINITION = """
name: orders
source:
  type: rest
  base_url: {url}
  path: /v1/orders
  token: {{env: PARTNER_API_TOKEN}}
  params: {{limit: 25}}
  next_cursor_path: meta.next_cursor
  rate_limit: {{requests: {rate}}}
  retry: {{attempts: 8, base_seconds: 0.01}}
cursor: {{field: updated_at, initial: "2026-01-01T00:00:00Z"}}
key: [order_id]
columns: {{order_id: string, customer_id: string, amount: decimal, updated_at: timestamp}}
destination: {{type: object_storage, url: "{out}"}}
"""


@pytest.fixture(autouse=True)
def _environment(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Iterator[None]:
    monkeypatch.setenv("PARTNER_API_TOKEN", TOKEN)
    monkeypatch.setenv("INGESTLANE_STATE_DIR", str(tmp_path / "state"))
    yield
    structlog.reset_defaults()


def write(tmp_path: Path, url: str, rate: int = 100_000) -> str:
    path = tmp_path / "orders.yml"
    path.write_text(DEFINITION.format(url=url, out=(tmp_path / "out").as_posix(), rate=rate), encoding="utf-8")
    return str(path)


def test_run_state_reset(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    orders = make_orders(300)
    with running(orders, failure_rate=0.2) as server:
        path = write(tmp_path, server.url)
        assert main(["validate", path]) == 0
        assert "orders is valid" in capsys.readouterr().out.replace(path, "orders").replace(": orders", "")
        assert main(["state", "orders"]) == 1
        capsys.readouterr()

        assert main(["run", path]) == 0
        captured = capsys.readouterr()
        summary = json.loads(captured.out)
        assert (summary["rows"], summary["rejected"]) == (297, 3)
        assert TOKEN not in captured.err

        assert main(["run", path]) == 0
        assert json.loads(capsys.readouterr().out)["rows"] == 0
        assert main(["state", "orders"]) == 0
        assert json.loads(capsys.readouterr().out)["watermark"] == summary["watermark"]

        assert main(["state", "orders", "--reset"]) == 2
        assert SqliteCheckpoints(tmp_path / "state").load("orders") is not None
        assert main(["state", "orders", "--reset", "--yes"]) == 0
        assert SqliteCheckpoints(tmp_path / "state").load("orders") is None
    assert {line["problems"][0]["rule"] for line in read_rejects(tmp_path / "out")} == {"decimal"}


def test_exit_codes(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["run", str(tmp_path / "absent.yml")]) == 2
    with running(make_orders(5)) as server:
        path = write(tmp_path, server.url)
        with SqliteCheckpoints(tmp_path / "state").lock("orders"):
            assert main(["run", path]) == 3
            assert main(["state", "orders", "--reset", "--yes"]) == 3
        monkeypatch.setenv("PARTNER_API_TOKEN", "wrong-but-secret")
        assert main(["run", path]) == 1
        error = capsys.readouterr().err
        assert "answered 401 (is the token right?)" in error
        assert "wrong-but-secret" not in error
        monkeypatch.delenv("PARTNER_API_TOKEN")
        assert main(["run", path]) == 2


def test_state_of_an_unfinished_window(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    window = Window("w1", Bounds(T0, True, T0 + timedelta(days=1)), T0)
    state = PipelineState("f", None, WindowState(window, 3, {"page": "x"}, T0, 10, 2))
    SqliteCheckpoints(tmp_path / "state").save("orders", state)
    assert main(["state", "orders"]) == 0
    assert json.loads(capsys.readouterr().out) == {
        "pipeline": "orders",
        "watermark": None,
        "unfinished_window": {
            "id": "w1",
            "lower": "2026-01-01T00:00:00+00:00",
            "upper": "2026-01-02T00:00:00+00:00",
            "batches_done": 3,
            "rows": 10,
            "rejected": 2,
        },
    }


def test_run_shows_the_warnings(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    with running(make_orders(1)) as server:
        assert main(["run", write(tmp_path, server.url), "--log-json"]) == 0
    messages = [json.loads(line).get("message", "") for line in capsys.readouterr().err.splitlines()]
    assert any("the token travels unencrypted" in message for message in messages)


def events(stderr: str) -> dict[str, dict[str, Any]]:
    return {
        body["event"]: body for line in stderr.splitlines() if line.startswith("{") for body in [json.loads(line)]
    }


def test_a_run_ends_with_one_event_for_monitoring(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    with running(make_orders(5, invalid_every=0)) as server:
        assert main(["run", write(tmp_path, server.url), "--log-json"]) == 0
    logged = events(capsys.readouterr().err)
    assert logged["run_complete"]["rows"] == 5
    assert "run_failed" not in logged


def test_a_failed_run_is_logged(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("PARTNER_API_TOKEN", "wrong-but-secret")
    with running(make_orders(5)) as server:
        assert main(["run", write(tmp_path, server.url), "--log-json"]) == 1
    error = capsys.readouterr().err
    failed = events(error)["run_failed"]
    assert (failed["level"], failed["pipeline"], failed["error"]) == ("error", "orders", "ApiStatusError")
    assert "401" in failed["message"]
    assert "wrong-but-secret" not in error


def test_an_unexpected_error_is_logged_without_its_text(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    def broken(*_: Any, **__: Any) -> None:
        raise RuntimeError("a value from a record")

    monkeypatch.setattr("ingestlane.cli.run_pipeline", broken)
    with pytest.raises(RuntimeError):
        main(["run", write(tmp_path, "http://127.0.0.1:1"), "--log-json"])
    failed = events(capsys.readouterr().err)["run_failed"]
    assert failed["error"] == "RuntimeError"
    assert "message" not in failed


@pytest.mark.parametrize("name", ["../../orders", "orders.yml", ""])
def test_state_wants_a_name_not_a_path(name: str) -> None:
    with pytest.raises(SystemExit):
        main(["state", name, "--reset", "--yes"])


def test_interrupt(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    def interrupted(*_: Any, **__: Any) -> None:
        raise KeyboardInterrupt

    monkeypatch.setattr("ingestlane.cli.run_pipeline", interrupted)
    assert main(["run", write(tmp_path, "http://127.0.0.1:1")]) == 130
    assert "run the same command again" in capsys.readouterr().err


def test_connectors(capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["connectors"]) == 0
    assert "ingestlane.sources.rest:RestSource" in capsys.readouterr().out


def test_killed_process_loses_and_repeats_nothing(tmp_path: Path) -> None:
    """No simulation: the operating system kills the process, several times, while it is working."""
    orders = make_orders(1000, invalid_every=0)
    store = SqliteCheckpoints(tmp_path / "state")
    with running(orders, failure_rate=0.1) as server:
        command = [sys.executable, "-m", "ingestlane", "run", write(tmp_path, server.url, rate=40)]
        kills, before = 0, 0
        while kills < 3:
            process = subprocess.Popen(command, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            deadline = time.monotonic() + 30
            while time.monotonic() < deadline:
                state = store.load("orders")
                done = state.window.sequence if state and state.window else 0
                if done > before + 2:
                    break
                assert process.poll() is None, "it finished before it could be killed"
                time.sleep(0.01)
            process.kill()
            process.wait()
            kills, before = kills + 1, done
        assert 0 < sum(ids(tmp_path / "out").values()) < 1000
        subprocess.run(command, check=True, capture_output=True, timeout=60)
    assert ids(tmp_path / "out") == Counter(order["order_id"] for order in orders)
