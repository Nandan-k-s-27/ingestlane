from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
import s3fs
import sqlalchemy as sa

from ingestlane import run_pipeline
from ingestlane.checkpoints import SqliteCheckpoints
from ingestlane.destinations import ObjectStorageDestination
from ingestlane.errors import DestinationError
from ingestlane.model import Bounds
from ingestlane.runner import Runner
from ingestlane.sources.database import DatabaseSource
from tests.support import (
    CrashingCheckpoints,
    CrashingDestination,
    CrashingSource,
    Faults,
    SimulatedCrash,
    ids,
    pipeline,
    read_rows,
)

pytestmark = pytest.mark.integration
NOW = datetime(2027, 1, 1, tzinfo=UTC)


def database_pipeline(table: str, url: str, **changes: Any) -> Any:
    return pipeline(
        source={"type": "database", "dsn": {"env": "DSN"}, "table": table, "batch_size": 100},
        columns={"id": "integer", "code": "string", "amount": "decimal(12,2)", "updated_at": "timestamp"},
        key=["id", "code"],
        destination={"type": "object_storage", "url": url},
        **changes,
    )


@pytest.fixture
def engine(postgres: str, monkeypatch: pytest.MonkeyPatch) -> Any:
    monkeypatch.setenv("DSN", postgres)
    engine = sa.create_engine(postgres)
    yield engine
    engine.dispose()


def execute(engine: sa.Engine, *statements: str) -> None:
    with engine.begin() as connection:
        for statement in statements:
            connection.execute(sa.text(statement))


TABLE = (
    'CREATE TABLE {name} (id bigint, code text COLLATE "en-x-icu", amount numeric(12,2), '
    "updated_at {type} NOT NULL, PRIMARY KEY (id, code))"
)


@pytest.mark.parametrize("kind", ["timestamptz", "timestamp"])
def test_postgres_to_s3_with_crashes(engine: sa.Engine, s3: str, tmp_path: Path, kind: str) -> None:
    """Microseconds, ties, a composite key with a language-specific sort order, and a crash at many points."""
    name = f"shop.orders_{kind}"
    execute(
        engine,
        "SET TIME ZONE 'UTC'",
        "CREATE SCHEMA IF NOT EXISTS shop",
        TABLE.format(name=name, type=kind),
        f"INSERT INTO {name} SELECT n / 3, (ARRAY['a','B','é'])[n % 3 + 1], n / 7.0, "
        "timestamp '2026-01-01' + (n / 40) * interval '1.000001 second' FROM generate_series(0, 999) n",
    )
    definition, store = database_pipeline(name, s3), SqliteCheckpoints(tmp_path)

    def run(faults: Faults) -> None:
        source = DatabaseSource.create(definition)
        destination = ObjectStorageDestination(s3, definition.columns)
        try:
            Runner(
                definition,
                CrashingSource(source, faults),
                CrashingDestination(destination, faults),
                CrashingCheckpoints(store, faults),
                lambda: NOW,
            ).run()
        finally:
            source.close()

    for crash_at in (3, 6, 9, 11, 14, 17):
        with pytest.raises(SimulatedCrash):
            run(Faults(crash_at))
    run(Faults())
    rows = read_rows(s3)
    assert len(rows) == 1000
    assert len({(row["id"], row["code"]) for row in rows}) == 1000
    assert max(row["updated_at"] for row in rows) == datetime(2026, 1, 1, tzinfo=UTC) + timedelta(
        seconds=24, microseconds=24
    )


def test_rows_updated_while_paging_are_not_lost(engine: sa.Engine, s3: str, tmp_path: Path) -> None:
    execute(
        engine,
        TABLE.format(name="moving", type="timestamptz"),
        "INSERT INTO moving SELECT n, 'x', n, timestamptz '2026-01-01 00:00Z' + n * interval '1 second' "
        "FROM generate_series(1, 300) n",
    )
    definition, store = database_pipeline("moving", s3), SqliteCheckpoints(tmp_path)
    faults = Faults(6)  # right after the second batch is written, before its checkpoint
    source = DatabaseSource.create(definition)
    destination = CrashingDestination(ObjectStorageDestination(s3, definition.columns), faults)
    with pytest.raises(SimulatedCrash):
        Runner(definition, source, destination, store, lambda: NOW).run()
    source.close()
    execute(
        engine, "UPDATE moving SET amount = -1, updated_at = timestamptz '2026-02-01 00:00Z' WHERE id % 50 = 0"
    )
    run_pipeline(definition, checkpoints=store, now=NOW)
    rows = read_rows(s3)
    assert {row["id"] for row in rows} == set(range(1, 301))
    assert {row["id"] for row in rows if row["amount"] == -1} == {50, 100, 150, 200, 250, 300}
    versions = [(row["id"], row["updated_at"]) for row in rows]
    assert len(versions) == len(set(versions)), "the same version of a row was delivered twice"


def test_postgres_infinity_does_not_stop_the_run(engine: sa.Engine, s3: str, tmp_path: Path) -> None:
    execute(
        engine,
        TABLE.format(name="endless", type="timestamptz"),
        "INSERT INTO endless VALUES (1, 'a', 1, '2026-01-02 00:00Z'), (2, 'b', 1, 'infinity')",
    )
    summary = run_pipeline(database_pipeline("endless", s3), checkpoints=SqliteCheckpoints(tmp_path), now=NOW)
    assert (summary.rows, summary.watermark) == (1, datetime(2026, 1, 2, tzinfo=UTC))


def test_a_connection_killed_by_the_server_is_replaced(engine: sa.Engine, s3: str) -> None:
    execute(
        engine,
        TABLE.format(name="cut", type="timestamptz"),
        "INSERT INTO cut SELECT n, 'x', n, '2026-01-02 00:00Z' FROM generate_series(1, 250) n",
    )
    source = DatabaseSource.create(database_pipeline("cut", s3))
    bounds = source.plan(Bounds(datetime(2026, 1, 1, tzinfo=UTC), True), NOW)
    assert bounds is not None
    batches = source.read(bounds, None)
    found = [record["id"] for record in next(batches).records if isinstance(record, dict)]
    kill = (
        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
        "WHERE pid <> pg_backend_pid() AND datname = current_database()"
    )
    execute(engine, kill)
    found += [record["id"] for batch in batches for record in batch.records if isinstance(record, dict)]
    source.close()
    assert found == list(range(1, 251))


def test_s3_to_s3(s3: str, tmp_path: Path) -> None:
    filesystem = s3fs.S3FileSystem()
    for number in range(3):
        filesystem.pipe_file(f"{s3}/in/{number}.csv", f"order_id\no{number}a\no{number}b\n".encode())
    definition = pipeline(
        source={"type": "object_storage", "url": f"{s3}/in", "format": "csv", "min_age": 0},
        cursor={"initial": "2026-01-01T00:00:00Z"},
        columns={"order_id": "string"},
        destination={"type": "object_storage", "url": f"{s3}/out"},
    )
    store = SqliteCheckpoints(tmp_path)
    assert run_pipeline(definition, checkpoints=store, now=datetime.now(UTC) + timedelta(minutes=1)).rows == 6
    assert run_pipeline(definition, checkpoints=store, now=datetime.now(UTC) + timedelta(minutes=2)).rows == 0
    assert len(ids(f"{s3}/out")) == 6


def test_refused_credentials_are_one_clear_error(
    engine: sa.Engine, s3: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    execute(
        engine, TABLE.format(name="one", type="timestamptz"), "INSERT INTO one VALUES (1, 'a', 1, '2026-01-02')"
    )
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "wrong-but-secret")
    s3fs.S3FileSystem.clear_instance_cache()
    with pytest.raises(DestinationError) as error:
        run_pipeline(database_pipeline("one", s3), checkpoints=SqliteCheckpoints(tmp_path), now=NOW)
    assert "wrong-but-secret" not in str(error.value)
