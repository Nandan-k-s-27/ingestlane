"""Checkpoints in a SQLite file. Good for one machine; see docs/design.md for the limits."""

import sqlite3
from collections.abc import Iterator
from contextlib import closing, contextmanager
from datetime import UTC, datetime
from pathlib import Path

from ingestlane.checkpoints.serialize import dumps, loads
from ingestlane.errors import CheckpointError, PipelineLocked
from ingestlane.model import PipelineState

SCHEMA_VERSION = 1


class SqliteCheckpoints:
    def __init__(self, directory: str | Path) -> None:
        self.directory = Path(directory)
        self.path = self.directory / "state.db"

    @contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        try:
            self.directory.mkdir(parents=True, exist_ok=True)
            with closing(sqlite3.connect(self.path, timeout=30, autocommit=True)) as connection:
                # The checkpoint may say "written" only after the disk agrees, even if the power fails.
                connection.execute("PRAGMA synchronous = FULL")
                version = connection.execute("PRAGMA user_version").fetchone()[0]
                if version > SCHEMA_VERSION:
                    raise CheckpointError(f"{self.path} was written by a newer version of ingestlane")
                if version < SCHEMA_VERSION:
                    connection.execute(
                        "CREATE TABLE IF NOT EXISTS checkpoint ("
                        "pipeline TEXT PRIMARY KEY, state TEXT NOT NULL, saved_at TEXT NOT NULL)"
                    )
                    connection.execute(f"PRAGMA user_version = {SCHEMA_VERSION}")
                yield connection
        except (sqlite3.Error, OSError) as exc:
            raise CheckpointError(f"cannot use the checkpoint file {self.path}: {exc}") from exc

    @contextmanager
    def lock(self, pipeline: str) -> Iterator[None]:
        """Hold an exclusive SQLite lock on a small file.

        The operating system releases it when the process dies, however it dies. A lock row in a table would
        stay behind after `kill -9` and need a timeout that is always either too short or too long.
        """
        folder = self.directory / "locks"
        try:
            folder.mkdir(parents=True, exist_ok=True)
            connection = sqlite3.connect(folder / f"pipeline-{pipeline}.lock", timeout=0, autocommit=True)
        except (sqlite3.Error, OSError) as exc:
            raise CheckpointError(f"cannot create a lock in {folder}: {exc}") from exc
        with closing(connection):
            try:
                connection.execute("BEGIN EXCLUSIVE")
            except sqlite3.OperationalError as exc:
                if exc.sqlite_errorcode & 0xFF == sqlite3.SQLITE_BUSY:
                    raise PipelineLocked(f"pipeline {pipeline} is already running") from None
                raise CheckpointError(f"cannot lock {pipeline}: {exc}") from exc
            yield

    def load(self, pipeline: str) -> PipelineState | None:
        with self._connect() as connection:
            row = connection.execute("SELECT state FROM checkpoint WHERE pipeline = ?", (pipeline,)).fetchone()
        return None if row is None else loads(row[0])

    def save(self, pipeline: str, state: PipelineState) -> None:
        with self._connect() as connection:
            connection.execute(
                "INSERT INTO checkpoint (pipeline, state, saved_at) VALUES (?, ?, ?) "
                "ON CONFLICT (pipeline) DO UPDATE SET state = excluded.state, saved_at = excluded.saved_at",
                (pipeline, dumps(state), datetime.now(UTC).isoformat()),
            )

    def delete(self, pipeline: str) -> bool:
        with self._connect() as connection:
            return connection.execute("DELETE FROM checkpoint WHERE pipeline = ?", (pipeline,)).rowcount > 0
