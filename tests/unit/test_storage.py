"""Destination and checkpoint store."""

import json
import os
import sqlite3
import subprocess
import sys
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any
from uuid import UUID

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from hypothesis import given
from hypothesis import strategies as st

from ingestlane.checkpoints import SqliteCheckpoints
from ingestlane.checkpoints.serialize import dumps, loads
from ingestlane.codec import decode, encode
from ingestlane.config import ColumnSpec
from ingestlane.destinations import ObjectStorageDestination
from ingestlane.destinations.object_storage import plain
from ingestlane.errors import CheckpointError, ConfigError, DestinationError, PipelineLocked
from ingestlane.model import Bounds, OutputBatch, PipelineState, Problem, Reject, Window, WindowState
from ingestlane.storage import open_filesystem
from tests.support import read_manifests, read_rejects, read_rows

T0 = datetime(2026, 1, 1, tzinfo=UTC)
WINDOW = Window("w1", Bounds(T0, True, T0), T0)
COLUMNS = {"id": ColumnSpec(type="integer"), "amount": ColumnSpec(type="decimal(10,2)")}


def batch(sequence: int, *numbers: int, rejects: tuple[Reject, ...] = ()) -> OutputBatch:
    return OutputBatch(WINDOW, sequence, [(n, Decimal("1.50")) for n in numbers], rejects)


BAD = Reject(0, (Problem("id", "integer", "no"),), {"id": "\ud800", "x": float("nan"), "y": Decimal("0.1")})


@pytest.fixture(params=["local", "memory"])
def root(request: pytest.FixtureRequest, tmp_path: Path) -> str:
    return str(tmp_path / "out") if request.param == "local" else f"memory://{tmp_path.name}"


def test_files_carry_types_and_origin(tmp_path: Path) -> None:
    ObjectStorageDestination(str(tmp_path), COLUMNS).write(batch(0, 7))
    table = pq.ParquetFile(tmp_path / "ingest_window=w1" / "part-00000000.parquet").read()
    assert table.schema.field("amount").type == pa.decimal128(10, 2)
    assert table.to_pylist() == [
        {
            "id": 7,
            "amount": Decimal("1.50"),
            "_ingestlane_batch_id": "w1-00000000",
            "_ingestlane_loaded_at": T0,
        }
    ]


def test_a_replay_replaces_even_with_less_data(root: str) -> None:
    destination = ObjectStorageDestination(root, COLUMNS)
    destination.write(batch(0, 1, 2, rejects=(BAD,)))
    destination.write(batch(0, 1, 2))
    assert [row["id"] for row in read_rows(root)] == [1, 2]
    assert read_rejects(root) == []
    destination.write(batch(0))
    assert read_rows(root) == []


def test_rollback_removes_only_what_was_not_checkpointed(root: str) -> None:
    destination = ObjectStorageDestination(root, COLUMNS)
    for sequence in range(3):
        destination.write(batch(sequence, sequence, rejects=(BAD,)))
    destination.write(replace(batch(5, 99), window=replace(WINDOW, id="other")))
    destination.rollback(WINDOW, 1)
    assert sorted(row["id"] for row in read_rows(root)) == [0, 99]
    assert len(read_rejects(root)) == 1
    destination.rollback(replace(WINDOW, id="never-written"), 0)


def test_rollback_clears_half_written_files_and_leaves_strangers(tmp_path: Path) -> None:
    destination = ObjectStorageDestination(str(tmp_path), COLUMNS)
    destination.write(batch(0, 1))
    folder = tmp_path / "ingest_window=w1"
    (folder / ".tmp-abc").write_bytes(b"half")
    (folder / "notes.txt").write_text("mine")
    destination.rollback(WINDOW, 1)
    assert sorted(path.name for path in folder.iterdir()) == ["notes.txt", "part-00000000.parquet"]


def test_a_failed_write_leaves_no_file(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    def full(_: int) -> None:
        raise OSError(28, "No space left on device")

    monkeypatch.setattr(os, "fsync", full)
    with pytest.raises(DestinationError, match="No space left"):
        ObjectStorageDestination(str(tmp_path), COLUMNS).write(batch(0, 1))
    assert [path for path in tmp_path.rglob("*") if path.is_file()] == []


def test_a_failed_replacement_keeps_the_old_file(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    destination = ObjectStorageDestination(str(tmp_path), COLUMNS)
    destination.write(batch(0, 1))

    def full(_: int) -> None:
        raise OSError(28, "No space left on device")

    monkeypatch.setattr(os, "fsync", full)
    with pytest.raises(DestinationError):
        destination.write(batch(0, 2))
    assert [row["id"] for row in read_rows(tmp_path)] == [1]


def test_manifest(tmp_path: Path) -> None:
    destination = ObjectStorageDestination(str(tmp_path), COLUMNS)
    destination.write(batch(0, 1, 2))
    later = T0 + timedelta(days=1)
    destination.commit(WindowState(replace(WINDOW, bounds=Bounds(T0, True, later)), 1, rows=2))
    destination.commit(WindowState(replace(WINDOW, id="empty"), 1))
    manifests = list((tmp_path / "_manifests").iterdir())
    assert [path.name for path in manifests] == ["w1.json"]
    body = json.loads(manifests[0].read_text())
    assert (body["rows"], body["files"]) == (2, ["ingest_window=w1/part-00000000.parquet"])
    assert (body["lower"], body["lower_inclusive"], body["upper"]) == (T0.isoformat(), True, later.isoformat())


def test_a_window_that_starts_again_has_no_manifest(root: str) -> None:
    destination = ObjectStorageDestination(root, COLUMNS)
    destination.write(batch(0, 1))
    destination.commit(WindowState(WINDOW, 1, rows=1))
    destination.rollback(WINDOW, 1)
    assert len(read_manifests(root)) == 1
    destination.rollback(WINDOW, 0)
    assert read_manifests(root) == []


def test_rejects_hold_any_value() -> None:
    values = {"a": [b"\x01", UUID(int=0), date(2026, 1, 1)], "b": float("inf"), 3: None}
    assert json.loads(json.dumps(plain(values), allow_nan=False)) == {
        "a": ["01", "00000000-0000-0000-0000-000000000000", "2026-01-01"],
        "b": "inf",
        "3": None,
    }


def test_unknown_storage() -> None:
    with pytest.raises(ConfigError, match="unsupported storage"):
        open_filesystem("nope://bucket")


def test_storage_that_needs_a_package(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "gcsfs", None)
    with pytest.raises(ConfigError, match="gs storage needs an extra package"):
        open_filesystem("gs://bucket")


keys = (
    st.integers()
    | st.text()
    | st.decimals(allow_nan=False)
    | st.floats(allow_nan=False)
    | st.datetimes()
    | st.datetimes(timezones=st.just(UTC))
    | st.dates()
    | st.uuids()
    | st.binary()
)


@given(value=keys)
def test_keys_survive_the_checkpoint(value: object) -> None:
    restored = decode(json.loads(json.dumps(encode(value))))
    assert restored == value
    assert type(restored) is type(value)


def test_codec_refuses_what_cannot_be_ordered() -> None:
    for value in (True, None, [1]):
        with pytest.raises(TypeError):
            encode(value)
    for saved in (["int", "x"], ["nope", "1"], "int", None):
        with pytest.raises(CheckpointError):
            decode(saved)


STATE = PipelineState("f", T0, WindowState(WINDOW, 3, {"page": "x"}, T0, 10, 1, "s"))


@pytest.mark.parametrize(
    "state", [STATE, PipelineState("f"), PipelineState("f", 12), replace(STATE, watermark=None)]
)
def test_state_round_trip(tmp_path: Path, state: PipelineState) -> None:
    assert loads(dumps(state)) == state
    store = SqliteCheckpoints(tmp_path)
    assert store.load("p") is None
    store.save("p", PipelineState("older"))
    store.save("p", state)
    assert SqliteCheckpoints(tmp_path).load("p") == state
    assert store.delete("p")
    assert not store.delete("p")


def test_damaged_and_newer_checkpoints(tmp_path: Path) -> None:
    older = dumps(STATE).replace(', "shape": "s"', "")
    assert older != dumps(STATE)
    assert loads(older).window == replace(STATE.window, shape="")  # type: ignore[type-var]
    with pytest.raises(CheckpointError, match="damaged"):
        loads('{"fingerprint": "x"}')
    store = SqliteCheckpoints(tmp_path)
    store.save("p", STATE)
    connection = sqlite3.connect(store.path)
    connection.execute("PRAGMA user_version = 99")
    connection.close()
    with pytest.raises(CheckpointError, match="newer version"):
        store.load("p")
    store.path.write_bytes(b"this is not a database, but it is long enough to look like one" * 20)
    with pytest.raises(CheckpointError, match="cannot use the checkpoint file"):
        store.load("p")


def test_state_folder_is_a_file(tmp_path: Path) -> None:
    (tmp_path / "state").write_text("")
    store = SqliteCheckpoints(tmp_path / "state")
    with pytest.raises(CheckpointError):
        store.load("p")
    with pytest.raises(CheckpointError), store.lock("p"):
        pass


HOLD = """
import sys, time
from ingestlane.checkpoints import SqliteCheckpoints
with SqliteCheckpoints(sys.argv[1]).lock("p"):
    print("held", flush=True)
    time.sleep(60)
"""


def test_the_lock_dies_with_its_process(tmp_path: Path) -> None:
    store = SqliteCheckpoints(tmp_path)
    holder: subprocess.Popen[Any] = subprocess.Popen(
        [sys.executable, "-c", HOLD, str(tmp_path)], stdout=subprocess.PIPE
    )
    try:
        assert holder.stdout is not None
        assert holder.stdout.readline().strip() == b"held"
        with pytest.raises(PipelineLocked), store.lock("p"):
            pass
        with store.lock("another"):
            pass
    finally:
        holder.kill()
        holder.communicate()
    with store.lock("p"):
        pass
