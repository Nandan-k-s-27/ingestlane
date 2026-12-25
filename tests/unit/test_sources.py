"""Behaviour that is specific to one connector. What they share is in tests/contract."""

import gzip
import json
import os
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx2
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import sqlalchemy as sa

from ingestlane.errors import ConfigError, PositionExpired, SourceError
from ingestlane.model import Batch, Bounds, Malformed
from ingestlane.sources.database import DatabaseConfig, DatabaseSource
from ingestlane.sources.object_storage import ObjectStorageConfig, ObjectStorageSource
from ingestlane.sources.rest import RestConfig, RestSource

T0 = datetime(2026, 1, 1, tzinfo=UTC)
NOW = T0 + timedelta(days=30)
ALL = Bounds(T0, True, NOW)


def records(batches: list[Batch]) -> list[Any]:
    return [record for batch in batches for record in batch.records]


# --- REST -------------------------------------------------------------------------------------------------


def rest(answer: Callable[[httpx2.Request], httpx2.Response], **options: Any) -> RestSource:
    config = RestConfig.model_validate(
        {"type": "rest", "base_url": "https://api.example.com/v1/", "path": "/orders"} | options
    )
    return RestSource(config, transport=httpx2.MockTransport(answer), sleep=lambda _: None)


def fixed(body: Any, status: int = 200) -> Callable[[httpx2.Request], httpx2.Response]:
    return lambda _: httpx2.Response(status, json=body)


def test_rest_sends_the_window(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("KEY", "k1")
    seen: list[httpx2.Request] = []

    def answer(request: httpx2.Request) -> httpx2.Response:
        seen.append(request)
        return httpx2.Response(200, json={"data": [], "next_cursor": "b" if len(seen) == 1 else None})

    params = {"open": True, "limit": 5, "api_key": {"env": "KEY"}}
    source = rest(
        answer, until_param="until", params=params, token={"env": "KEY"}, token_header="X-Key", token_scheme=None
    )
    list(source.read(ALL, None))
    source.close()
    assert seen[0].url.path == "/v1/orders"
    assert dict(seen[0].url.params) == {
        "open": "true",
        "limit": "5",
        "api_key": "k1",
        "updated_since": "2026-01-01T00:00:00Z",
        "until": "2026-01-31T00:00:00Z",
    }
    assert seen[1].url.params["cursor"] == "b"
    assert seen[1].headers["X-Key"] == "k1"


def test_rest_joins_small_pages() -> None:
    pages = {None: "1", "1": "2", "2": None}

    def answer(request: httpx2.Request) -> httpx2.Response:
        page = request.url.params.get("cursor")
        return httpx2.Response(200, json={"data": [{"page": page}], "next_cursor": pages[page]})

    batches = list(rest(answer, pages_per_batch=2).read(ALL, None))
    assert [len(batch.records) for batch in batches] == [2, 1]
    assert [batch.position for batch in batches] == [{"page": "2"}, {"page": None}]


@pytest.mark.parametrize(
    ("body", "options", "expected"),
    [
        ({"items": []}, {}, "records_path 'data' is not in the response"),
        ({"data": {"a": 1}}, {}, "expected a list"),
        ({"data": [], "next_cursor": "same"}, {}, "already read"),
        ([], {}, "records_path 'data' is not in the response"),
    ],
)
def test_rest_refuses_surprises(body: Any, options: dict[str, Any], expected: str) -> None:
    with pytest.raises(SourceError, match=expected):
        list(rest(fixed(body), **options).read(ALL, None))


def test_rest_accepts_the_usual_ways_to_say_nothing(logs: list[Any]) -> None:
    assert records(list(rest(fixed({"data": None, "next_cursor": None})).read(ALL, None))) == []
    assert records(list(rest(lambda _: httpx2.Response(204)).read(ALL, None))) == []
    assert records(list(rest(fixed([{"a": 1}]), records_path="", pagination="none").read(ALL, None))) == [{"a": 1}]
    assert logs == []
    list(rest(fixed({"data": [{"a": 1}]})).read(ALL, None))
    assert logs[0]["event"] == "next_page_not_in_response"


def test_rest_item_that_is_not_an_object() -> None:
    found = records(list(rest(fixed({"data": [1, {"a": 1}], "next_cursor": None})).read(ALL, None)))
    assert found == [Malformed("1", "is not a JSON object"), {"a": 1}]


def test_rest_expired_page() -> None:
    with pytest.raises(PositionExpired):
        list(rest(fixed({}, 410)).read(ALL, {"page": "old"}))
    with pytest.raises(SourceError) as error:
        list(rest(fixed({}, 410)).read(ALL, None))
    assert not isinstance(error.value, PositionExpired)


def test_rest_window_in_the_future_and_integer_window() -> None:
    source = rest(fixed({}))
    assert source.plan(Bounds(NOW, True), T0) is None
    assert source.plan(Bounds(5, False), NOW) == Bounds(5, False)


# --- Database ---------------------------------------------------------------------------------------------


@pytest.fixture
def database(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Callable[..., DatabaseSource]:
    url = f"sqlite:///{(tmp_path / 'db').as_posix()}"
    monkeypatch.setenv("DSN", url)

    def make(*statements: str, table: str = "orders", batch_size: int = 2, **options: Any) -> DatabaseSource:
        engine = sa.create_engine(url)
        with engine.begin() as connection:
            for statement in statements:
                connection.execute(sa.text(statement))
        engine.dispose()
        config = DatabaseConfig.model_validate(
            {"type": "database", "dsn": {"env": "DSN"}, "table": table, "batch_size": batch_size}
        )
        settings: dict[str, Any] = {"cursor": "at", "columns": ["id"]} | options
        return DatabaseSource(config, **settings)

    return make


CREATE = "CREATE TABLE orders (id INTEGER PRIMARY KEY, at TIMESTAMP)"


def read_all(source: DatabaseSource, lower: Bounds | None = None) -> list[Any]:
    try:
        bounds = source.plan(lower or Bounds(T0, True), NOW)
        return [] if bounds is None else [record["id"] for record in records(list(source.read(bounds, None)))]
    finally:
        source.close()


def test_sqlite_timestamps_in_two_formats(database: Callable[..., DatabaseSource]) -> None:
    """CURRENT_TIMESTAMP writes no fraction, SQLAlchemy does. As text these do not compare correctly."""
    values = "(1,'2026-01-01 00:00:00'), (2,'2026-01-01 00:00:00'), (3,'2026-01-01 00:00:00.000000'), "
    values += "(4,'2026-01-01 00:00:00'), (5,'2026-01-01 00:00:00.5'), (6,'2026-01-01 00:00:01')"
    assert read_all(database(CREATE, f"INSERT INTO orders VALUES {values}")) == [1, 2, 3, 4, 5, 6]


def test_a_row_dated_2099_does_not_poison_the_cursor(
    database: Callable[..., DatabaseSource], logs: list[Any]
) -> None:
    rows = "INSERT INTO orders VALUES (1,'2026-01-02 00:00:00.000000'), (2,'2099-01-01 00:00:00.000000')"
    source = database(CREATE, rows)
    bounds = source.plan(Bounds(T0, True), NOW)
    assert bounds is not None
    assert bounds.upper == datetime(2026, 1, 2, tzinfo=UTC)
    assert logs[0]["event"] == "rows_dated_in_the_future_are_deferred"
    source.close()


def test_null_cursors_are_reported(database: Callable[..., DatabaseSource], logs: list[Any]) -> None:
    rows = "INSERT INTO orders VALUES (1, NULL), (2,'2026-01-02 00:00:00.000000')"
    assert read_all(database(CREATE, rows)) == [2]
    assert logs[0]["event"] == "rows_without_cursor_are_never_read"


NO_KEY = "CREATE TABLE orders (id INTEGER, line INTEGER, at TIMESTAMP)"
SAME = "'2026-01-02 00:00:00.000000'"


def test_a_key_that_is_not_unique_is_caught(database: Callable[..., DatabaseSource]) -> None:
    source = database(NO_KEY, f"INSERT INTO orders VALUES (1,1,{SAME}), (1,2,{SAME}), (1,3,{SAME})", key=["id"])
    with pytest.raises(SourceError, match="Paging would lose one"):
        read_all(source)
    assert read_all(database(key=["id", "line"])) == [1, 1, 1]


def test_a_null_key_is_caught(database: Callable[..., DatabaseSource]) -> None:
    with pytest.raises(SourceError, match="contains NULL"):
        read_all(database(NO_KEY, f"INSERT INTO orders VALUES (NULL,1,{SAME})", key=["id"]))


def test_database_configuration_errors(
    database: Callable[..., DatabaseSource], monkeypatch: pytest.MonkeyPatch
) -> None:
    with pytest.raises(ConfigError, match="no primary key"):
        database(NO_KEY)
    with pytest.raises(ConfigError, match="has no column nope; it has id, line, at"):
        database(columns=["nope"], key=["id"])
    with pytest.raises(ConfigError, match="'missing' does not exist"):
        database(table="missing")
    with pytest.raises(ConfigError, match="not a date or timestamp"):
        database(cursor="line", key=["id"])
    monkeypatch.setenv("DSN", "not a url with hunter2")
    with pytest.raises(ConfigError, match="valid SQLAlchemy") as error:
        database()
    assert "hunter2" not in str(error.value)
    monkeypatch.setenv("DSN", "oracle+oracledb://x")
    with pytest.raises(ConfigError, match="driver 'oracledb' is not installed"):
        database()


def test_quoted_names_and_date_cursor(database: Callable[..., DatabaseSource]) -> None:
    source = database(
        'CREATE TABLE "select ""x; DROP TABLE y" ("order" INTEGER PRIMARY KEY, "a b" DATE)',
        """INSERT INTO "select ""x; DROP TABLE y" VALUES (1,'2025-12-31'), (2,'2026-01-01'), (3,'2026-01-02')""",
        table='select "x; DROP TABLE y',
        cursor="a b",
        columns=["order"],
    )
    bounds = source.plan(Bounds(T0, False), NOW)
    assert bounds is not None
    assert records(list(source.read(bounds, None))) == [{"order": 3}]
    source.close()


def test_a_lost_connection_is_retried(
    database: Callable[..., DatabaseSource], monkeypatch: pytest.MonkeyPatch
) -> None:
    waits: list[float] = []
    source = database(CREATE, f"INSERT INTO orders VALUES (1,{SAME})", sleep=waits.append)
    real, failures = source._engine.connect, [True, True]

    def connect() -> Any:
        if failures and failures.pop():
            raise sa.exc.OperationalError("SELECT 1", {}, Exception("server closed"), connection_invalidated=True)
        return real()

    monkeypatch.setattr(source._engine, "connect", connect)
    assert read_all(source) == [1]
    assert len(waits) == 2


def test_a_broken_value_is_a_source_error(database: Callable[..., DatabaseSource]) -> None:
    with pytest.raises(SourceError, match="reading 'orders' failed"):
        read_all(database(CREATE, "INSERT INTO orders VALUES (1,'2026-01-02Tgarbage')"))


# --- Files ------------------------------------------------------------------------------------------------


def put(path: Path, content: str | bytes, minute: int = 1) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(content.encode() if isinstance(content, str) else content)
    stamp = (T0 + timedelta(minutes=minute)).timestamp()
    os.utime(path, (stamp, stamp))
    return path


def files(url: Path | str, kind: str, *fields: str, **options: Any) -> ObjectStorageSource:
    config = ObjectStorageConfig.model_validate(
        {"type": "object_storage", "url": str(url), "format": kind, "batch_size": 2} | options
    )
    return ObjectStorageSource(config, fields or ("id",))


def test_csv_details(tmp_path: Path) -> None:
    put(tmp_path / "a.csv", '\ufeffid,note\n1,"two\nlines"\n\n2,\n3\n')
    found = records(list(files(tmp_path, "csv").read(ALL, None)))
    assert found == [
        {"id": "1", "note": "two\nlines"},
        {"id": "2", "note": None},
        Malformed("3", "has 1 fields, the header has 2"),
    ]


def test_jsonl_details(tmp_path: Path) -> None:
    put(tmp_path / "a.jsonl.gz", gzip.compress('{"id": 0.1}\n\n{"id": \n[1]\n{"id": "a\u2028b"}'.encode()))
    found = records(list(files(tmp_path, "jsonl").read(ALL, None)))
    assert str(found[0]["id"]) == "0.1"
    assert [type(item) for item in found] == [dict, Malformed, Malformed, dict]


def test_parquet_nanoseconds_nested_and_resume(tmp_path: Path) -> None:
    table = pa.table({"id": range(7), "at": pa.array([1_000_000_001] * 7, pa.timestamp("ns")), "other": ["x"] * 7})
    pq.write_table(table, tmp_path / "a.parquet", row_group_size=3)
    put(tmp_path / "a.parquet", (tmp_path / "a.parquet").read_bytes())
    whole = list(files(tmp_path, "parquet", "id", "at", "absent").read(ALL, None))
    assert whole[0].records[0] == {"id": 0, "at": datetime(1970, 1, 1, 0, 0, 1)}
    rest_of_it = list(files(tmp_path, "parquet").read(ALL, whole[1].position))
    assert [record["id"] for record in records(rest_of_it)] == [4, 5, 6]


def test_only_real_data_files_are_read(tmp_path: Path) -> None:
    root = tmp_path / "_landing"  # the folder that was asked for may have any name
    put(root / "2026" / "a.csv", "id\n1\n")
    for name in ("_SUCCESS", ".a.csv.crc", "_temporary/0/b.csv"):
        put(root / name, "id\n9\n")
    assert records(list(files(root, "csv").read(ALL, None))) == [{"id": "1"}]
    assert records(list(files(f"{root}/*/*.csv", "csv").read(ALL, None))) == [{"id": "1"}]


def test_empty_files_move_the_cursor(tmp_path: Path) -> None:
    put(tmp_path / "a.csv", "", minute=5)
    batches = list(files(tmp_path, "csv").read(ALL, None))
    assert [(list(batch.records), batch.high) for batch in batches] == [([], T0 + timedelta(minutes=5))]


def test_a_file_that_may_still_grow_is_left_alone(tmp_path: Path, logs: list[Any]) -> None:
    put(tmp_path / "a.csv", "id\n1\n", minute=1)
    put(tmp_path / "b.csv", "id\n2\n", minute=10)
    bounds = files(tmp_path, "csv").plan(Bounds(T0, True), T0 + timedelta(minutes=10, seconds=1))
    assert bounds is not None
    assert bounds.upper == T0 + timedelta(minutes=1)
    assert files(tmp_path / "absent", "csv").plan(Bounds(T0, True), NOW) is None
    assert logs[-1]["event"] == "no_files_found"


def test_a_file_replaced_during_the_run_is_left_for_the_next(tmp_path: Path) -> None:
    put(tmp_path / "a.csv", "id\n1\n", minute=1)
    changing = put(tmp_path / "b.csv", "id\n2\n", minute=2)
    source = files(tmp_path, "csv").read(ALL, None)
    first = next(source)
    put(changing, "id\n3\n", minute=60 * 24 * 40)
    assert [first, *source] == [first]


@pytest.mark.parametrize(
    ("kind", "content", "expected"),
    [
        ("parquet", b"not parquet", "cannot read .*a.x"),
        ("csv", b"id\ncaf\xe9\n", "UnicodeDecodeError"),
        ("csv", b"id,id\n1,2\n", "same name"),
        ("csv", b'id\n"open', "cannot read"),
        ("jsonl", b"\xff\xfe", "UnicodeDecodeError"),
    ],
)
def test_a_damaged_file_names_itself(tmp_path: Path, kind: str, content: bytes, expected: str) -> None:
    put(tmp_path / "a.x", content)
    with pytest.raises(SourceError, match=expected):
        list(files(tmp_path, kind).read(ALL, None))


def test_position_survives_json(tmp_path: Path) -> None:
    put(tmp_path / "a.jsonl", '{"id": 1}\n{"id": 2}\n{"id": 3}\n')
    first = next(files(tmp_path, "jsonl").read(ALL, None))
    saved = json.loads(json.dumps(first.position))
    assert records(list(files(tmp_path, "jsonl").read(ALL, saved))) == [{"id": 3}]
