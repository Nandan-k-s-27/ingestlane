"""Behaviour that is specific to one connector. What they share is in tests/contract."""

import csv
import gzip
import json
import os
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from itertools import islice
from pathlib import Path
from typing import Any

import httpx2
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import sqlalchemy as sa

from ingestlane import run_pipeline
from ingestlane.checkpoints import MemoryCheckpoints
from ingestlane.errors import ConfigError, PositionExpired, SourceError
from ingestlane.model import Batch, Bounds, Malformed
from ingestlane.sources.database import DatabaseConfig, DatabaseSource
from ingestlane.sources.object_storage import ObjectStorageConfig, ObjectStorageSource
from ingestlane.sources.rest import RestConfig, RestSource
from tests.support import ids, pipeline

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
    assert [batch.position for batch in batches] == [
        {"page": "2", "style": "cursor"},
        {"page": None, "style": "cursor"},
    ]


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


def test_rest_a_wrong_next_cursor_path_does_not_pass_for_the_last_page() -> None:
    """The first page alone would look like a complete run."""
    answer = fixed({"data": [{"a": 1}], "paging": {"next": "2"}})
    with pytest.raises(SourceError, match="'next_cursor' is not in the response"):
        list(rest(answer).read(ALL, None))
    quiet = rest(fixed({"data": [{"a": 1}]}), next_cursor_optional=True)
    assert records(list(quiet.read(ALL, None))) == [{"a": 1}]


@pytest.mark.parametrize(
    ("base", "path", "expected"),
    [
        ("https://a.example/v1", "/orders/", "/v1/orders/"),
        ("https://a.example/v1/orders/", "", "/v1/orders/"),
        ("https://a.example/v1/orders", "", "/v1/orders"),
        ("https://a.example/v1/", "/orders", "/v1/orders"),
        ("https://a.example", "orders", "/orders"),
    ],
)
def test_rest_keeps_the_slash_at_the_end(base: str, path: str, expected: str) -> None:
    seen: list[str] = []

    def answer(request: httpx2.Request) -> httpx2.Response:
        seen.append(request.url.path)
        return httpx2.Response(204)

    list(rest(answer, base_url=base, path=path).read(ALL, None))
    assert seen == [expected]


@pytest.mark.parametrize("style", ["next_url", "link_header"])
@pytest.mark.parametrize("echo", ["api_key", "Api_Key", "api%5Fkey", None])
def test_rest_a_secret_parameter_is_sent_but_never_saved(
    monkeypatch: pytest.MonkeyPatch, style: str, echo: str | None
) -> None:
    seen: list[httpx2.URL] = []
    odd = "b=1&a=x%20y+z%2B&b=%FF%FE&flag&sig=their-own"

    def answer(request: httpx2.Request) -> httpx2.Response:
        seen.append(request.url)
        page = int(request.url.params.get("page", "1"))
        host = "https://cdn.example.com" if page == 2 else "https://api.example.com"
        sent = request.url.params.get("api_key")
        repeated = f"{echo}={sent}&" if echo and sent else ""
        link = f"{host}/v1/orders?{repeated}page={page + 1}&{odd}" if page < 3 else None
        headers = {"Link": f'<{link}>; rel="next"'} if link else {}
        return httpx2.Response(200, json={"data": [{"page": page}], "next_cursor": link}, headers=headers)

    options: dict[str, Any] = {"pagination": style, "params": {"api_key": {"env": "KEY"}, "sig": {"env": "KEY"}}}
    monkeypatch.setenv("KEY", "old")
    first = next(rest(answer, **options).read(ALL, None))
    assert "old" not in json.dumps(first.position)
    monkeypatch.setenv("KEY", "rotated")
    assert records(list(rest(answer, **options).read(ALL, first.position))) == [{"page": 2}, {"page": 3}]
    assert [url.params.get("api_key") for url in seen] == ["old", "rotated", None]
    assert seen[1].query == b"page=2&b=1&a=x%20y+z%2B&b=%FF%FE&flag&api_key=rotated&sig=rotated"
    assert seen[2].query == f"page=3&{odd}".encode(), "another host keeps its own parameter of the same name"


@pytest.mark.parametrize("host", ["api", "cdn"])
@pytest.mark.parametrize(
    "repeated", ["api_key=a+b/c==9", "apiKey=a%2Bb%2Fc%3D%3D9", "token=a+b/c==9", "sig=a+b/c==9"]
)
def test_rest_a_secret_that_comes_back_in_another_form(
    monkeypatch: pytest.MonkeyPatch, host: str, repeated: str
) -> None:
    monkeypatch.setenv("KEY", "a+b/c==9")
    monkeypatch.setenv("TENANT", "ACME-0001")
    monkeypatch.setenv("SHORT", "2")
    needed = "customer=ACME-0001&page_token=ACME-0001&owner=a%2Bb%2Fc%3D%3D9&next_token=2&page=2"
    link = f"https://{host}.example.com/v1/orders?{repeated}&{needed}"

    def answer(request: httpx2.Request) -> httpx2.Response:
        return httpx2.Response(200, json={"data": [{"id": 1}], "next_cursor": link})

    params = {"api_key": {"env": "KEY"}, "tenant": {"env": "TENANT"}, "sig": {"env": "SHORT"}}
    first = next(rest(answer, pagination="next_url", params=params).read(ALL, None))
    assert first.position == {"page": f"https://{host}.example.com/v1/orders?{needed}", "style": "next_url"}


def test_rest_a_secret_in_a_link_of_an_older_checkpoint(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("KEY", "s3/cret")
    seen: list[bytes] = []

    def answer(request: httpx2.Request) -> httpx2.Response:
        seen.append(request.url.query)
        return httpx2.Response(204)

    options: dict[str, Any] = {"pagination": "next_url", "params": {"api_key": {"env": "KEY"}}}
    for host in ("api", "cdn"):
        saved = {"page": f"https://{host}.example.com/v1/orders?api_key=s3%2Fcret&page=2"}
        list(rest(answer, **options).read(ALL, saved))
    assert seen == [b"page=2&api_key=s3%2Fcret", b"page=2"]


def test_rest_an_error_after_the_first_page_does_not_mean_expired() -> None:
    def answer(request: httpx2.Request) -> httpx2.Response:
        first = request.url.params["cursor"] == "a"
        return httpx2.Response(200 if first else 410, json={"data": [], "next_cursor": "b"})

    with pytest.raises(SourceError) as error:
        list(rest(answer).read(ALL, {"page": "a"}))
    assert not isinstance(error.value, PositionExpired)


def test_rest_a_name_may_contain_a_dot() -> None:
    def answer(request: httpx2.Request) -> httpx2.Response:
        if "page=2" in str(request.url):
            return httpx2.Response(200, json={"odata.value": [{"n": 2}], "@odata.nextLink": None})
        link = "https://api.example.com/v1/orders?page=2"
        return httpx2.Response(200, json={"odata.value": [{"n": 1}], "@odata.nextLink": link})

    options = {"pagination": "next_url", "next_cursor_path": "@odata.nextLink", "records_path": "odata.value"}
    assert records(list(rest(answer, **options).read(ALL, None))) == [{"n": 1}, {"n": 2}]


def test_rest_a_saved_page_of_another_pagination_style_expires() -> None:
    with pytest.raises(PositionExpired, match="pagination has changed"):
        list(rest(fixed({}), pagination="next_url").read(ALL, {"page": "abc", "style": "cursor"}))
    body: dict[str, Any] = {"data": [], "next_cursor": None}
    assert records(list(rest(fixed(body)).read(ALL, {"page": "abc"}))) == [], "saved by an older version"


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


FORMS = {
    "SQLAlchemy": "%Y-%m-%d %H:%M:%S.%f",
    "CURRENT_TIMESTAMP": "%Y-%m-%d %H:%M:%S",
    "T": "%Y-%m-%dT%H:%M:%S",
    "T and microseconds": "%Y-%m-%dT%H:%M:%S.%f",
    "Z": "%Y-%m-%dT%H:%M:%SZ",
    "microseconds and Z": "%Y-%m-%dT%H:%M:%S.%fZ",
    "offset": "%Y-%m-%d %H:%M:%S+00:00",
}


@pytest.mark.parametrize("form", [*FORMS, "mixed", "date only"])
def test_sqlite_timestamps_of_other_programs(database: Callable[..., DatabaseSource], form: str) -> None:
    """Three runs over growing data, with four rows per timestamp. As text, T sorts after a space."""
    values = []
    for number in range(40):
        moment = T0 + timedelta(hours=(24 if form == "date only" else 9) * (number // 4))
        pattern = list(FORMS.values())[number % len(FORMS)] if form == "mixed" else FORMS.get(form, "%Y-%m-%d")
        values.append(f"({number}, '{moment.strftime(pattern)}')")
    source, bounds, found = database(CREATE, batch_size=3), Bounds(T0, True), []
    for part, now in ((slice(0, 20), T0 + timedelta(hours=100)), (slice(20, 40), NOW), (slice(0, 0), NOW)):
        if values[part]:
            database(f"INSERT INTO orders VALUES {', '.join(values[part])}").close()
        planned = source.plan(bounds, now)
        if planned is not None and planned.upper is not None:
            batches = source.read(planned, None)
            found += [record["id"] for record in records(list(batches))]
            bounds = Bounds(planned.upper, False)
    source.close()
    assert found == list(range(40))


@pytest.mark.parametrize("batch_size", [1, 2])
@pytest.mark.parametrize("form", ["SQLAlchemy", "CURRENT_TIMESTAMP", "T", "Z", "mixed"])
@pytest.mark.parametrize("key", ["at, id", "id, at", "seen, id"])
def test_sqlite_timestamps_inside_the_key(
    database: Callable[..., DatabaseSource], key: str, form: str, batch_size: int
) -> None:
    """The key defaults to the primary key, which often starts with the time. It is compared as text as well."""
    values = []
    for number in range(12):
        moment = T0 + timedelta(hours=9 * (number // 6))
        pattern = list(FORMS.values())[number % len(FORMS)] if form == "mixed" else FORMS[form]
        text = moment.strftime(pattern)
        values.append(f"({number}, '{text}', '{text}')")
    table = f"CREATE TABLE orders (id INTEGER, at TIMESTAMP, seen TIMESTAMP, PRIMARY KEY ({key}))"
    source = database(table, f"INSERT INTO orders VALUES {', '.join(values)}", batch_size=batch_size)
    batches = []
    for batch in source.read(ALL, None):
        batches.append(batch)
        assert len(batches) <= 12, "the same rows are read again and again"
    found = [record["id"] for record in records(batches)]
    if form != "mixed":
        assert found == list(range(12))
    # Rows of one moment may come in any fixed order, here in that of the stored text.
    assert (sorted(found[:6]), sorted(found[6:])) == (list(range(6)), list(range(6, 12)))
    for done in range(1, len(batches)):
        rest_of_it = records(list(source.read(ALL, batches[done - 1].position)))
        assert [record["id"] for record in rest_of_it] == found[done * batch_size :]
    older = {"after": [["timestamp", "2026-01-02T00:00:00"]] * 3}
    with pytest.raises(PositionExpired, match="older version"):
        list(source.read(ALL, older))
    source.close()


@pytest.mark.parametrize("batch_size", [1, 2])
def test_sqlite_keys_are_compared_as_they_are_stored(
    database: Callable[..., DatabaseSource], batch_size: int
) -> None:
    """SQLAlchemy rounds 2/3 to ten digits and 1.004 to the scale of the column, and a key may be any text."""
    keys = [
        "2.0/3",
        "2.0/3",
        "1.004",
        "1.006",
        "1.004",
        "1.01",
        "1",
        "9007199254740993",
        "9007199254740992",
        "'x'",
    ]
    rows = ", ".join(f"({number}, {SAME}, {key}, 'noon +05:30')" for number, key in enumerate(keys))
    table = "CREATE TABLE orders (id INTEGER, at TIMESTAMP, k NUMERIC(10,2), seen TIMESTAMP"
    source = database(
        f"{table}, PRIMARY KEY (k, seen, id))", f"INSERT INTO orders VALUES {rows}", batch_size=batch_size
    )
    batches = list(islice(source.read(ALL, None), 20))
    found = [record["id"] for record in records(batches)]
    assert found == [0, 1, 6, 2, 4, 3, 5, 8, 7, 9], "in the order of the stored keys, text last"
    for done in range(1, len(batches)):
        position = json.loads(json.dumps(batches[done - 1].position))
        rest_of_it = records(list(islice(source.read(ALL, position), 20)))
        assert [record["id"] for record in rest_of_it] == found[done * batch_size :]
    source.close()


@pytest.mark.parametrize("text", ["00:00:00+05:30", "00:00:00.123+05", "00:00:00.123+00", "noon"])
def test_sqlite_text_with_another_offset_is_refused(database: Callable[..., DatabaseSource], text: str) -> None:
    with pytest.raises(SourceError, match="'at' holds text that is not a UTC timestamp"):
        read_all(database(CREATE, f"INSERT INTO orders VALUES (1,'2026-01-02 {text}')"))


def test_a_cursor_that_is_the_key_is_sorted_by_once(
    database: Callable[..., DatabaseSource], monkeypatch: pytest.MonkeyPatch
) -> None:
    """SQL Server refuses ORDER BY id, id."""
    source, queries = database(CREATE, cursor="id", cursor_type="integer"), list[str]()

    def remember(query: Any) -> list[Any]:
        queries.append(str(query))
        return []

    monkeypatch.setattr(source, "_rows", remember)
    list(source.read(Bounds(0, True, 9), None))
    assert queries[-1].split("ORDER BY ")[1].split("\n")[0].strip() == "orders.id"
    source.close()


@pytest.mark.parametrize("batch_size", [1, 3, 10])
def test_a_sqlite_numeric_cursor_outside_the_key(database: Callable[..., DatabaseSource], batch_size: int) -> None:
    rows = ", ".join(f"('{name}', {2**53 + n // 2})" for n, name in enumerate("fedcba"))
    options: dict[str, Any] = {"table": "big", "cursor": "n", "cursor_type": "integer", "batch_size": batch_size}
    options |= {"columns": ("id", "n")}
    source = database(
        "CREATE TABLE big (id TEXT PRIMARY KEY, n NUMERIC)", f"INSERT INTO big VALUES {rows}", **options
    )
    batches = list(islice(source.read(Bounds(0, True, 2**53 + 9), None), 10))
    assert [record["id"] for record in records(batches)] == list("efcdab")
    rest_of_it = records(list(islice(source.read(Bounds(0, True, 2**53 + 9), batches[0].position), 10)))
    assert [record["id"] for record in rest_of_it] == list("efcdab")[batch_size:]
    source.close()


@pytest.mark.parametrize("form", ["SQLAlchemy", "CURRENT_TIMESTAMP", "T"])
def test_sqlite_can_use_an_index_if_all_timestamps_have_one_form(
    database: Callable[..., DatabaseSource], monkeypatch: pytest.MonkeyPatch, form: str
) -> None:
    source = database(CREATE, f"INSERT INTO orders VALUES (1, '{T0.strftime(FORMS[form])}')")
    queries, run = list[str](), source._rows

    def remember(query: Any) -> Any:
        queries.append(str(query))
        return run(query)

    monkeypatch.setattr(source, "_rows", remember)
    assert len(records(list(source.read(ALL, None)))) == 1
    assert "WHERE orders.at <= " in queries[-1]
    source.close()


@pytest.mark.parametrize("batch_size", [1, 3, 10])
def test_large_integers_in_a_sqlite_numeric_cursor(
    database: Callable[..., DatabaseSource], batch_size: int
) -> None:
    table = "CREATE TABLE big (id NUMERIC PRIMARY KEY)"
    rows = f"INSERT INTO big VALUES {', '.join(f'({2**53 + n})' for n in range(6))}"
    options: dict[str, Any] = {"table": "big", "cursor": "id", "cursor_type": "integer", "batch_size": batch_size}
    source = database(table, rows, **options)
    bounds = source.plan(Bounds(2**53, False), NOW)
    assert bounds == Bounds(2**53, False, 2**53 + 5)
    assert [int(record["id"]) for record in records(list(source.read(bounds, None)))] == [
        2**53 + n for n in range(1, 6)
    ]
    source.close()


def daily(overlap: str) -> Any:
    return pipeline(
        source={"type": "database", "dsn": {"env": "DSN"}, "table": "days", "batch_size": 2},
        cursor={"field": "day", "initial": "2026-01-01T00:00:00Z", "overlap": overlap},
        columns={"order_id": "integer", "day": "timestamp"},
    )


@pytest.mark.parametrize("overlap", ["PT0S", "P1D"])
def test_rows_added_later_on_the_same_day(
    database: Callable[..., DatabaseSource], tmp_path: Path, overlap: str
) -> None:
    """A date says nothing about the hour. The run at noon must not hide what is added in the evening."""
    table = "CREATE TABLE days (order_id INTEGER PRIMARY KEY, day DATE)"
    database(table, table="days", cursor="day", columns=["order_id"]).close()
    definition, store = daily(overlap), MemoryCheckpoints()
    definition = definition.model_copy(
        update={"destination": definition.destination.model_copy(update={"url": str(tmp_path / "out")})}
    )
    engine, number = sa.create_engine(os.environ["DSN"]), 0
    for day in range(5):
        for hour in (12, 23):
            with engine.begin() as connection:
                for _ in range(3):
                    number += 1
                    moment = T0 + timedelta(days=day)
                    connection.execute(
                        sa.text("INSERT INTO days VALUES (:id, :day)"), {"id": number, "day": f"{moment:%Y-%m-%d}"}
                    )
            run_pipeline(definition, checkpoints=store, now=T0 + timedelta(days=day, hours=hour))
    run_pipeline(definition, checkpoints=store, now=T0 + timedelta(days=5, hours=1))
    engine.dispose()
    found = ids(tmp_path / "out")
    assert set(found) == set(range(1, number + 1))
    if overlap == "PT0S":
        assert set(found.values()) == {1}


def test_many_rows_with_one_timestamp_are_read_once_each(database: Callable[..., DatabaseSource]) -> None:
    """The work grows with the rows, not with their square, and a restart inside the tie continues correctly."""
    steps = {}
    for count in (1000, 2000):
        rows = ", ".join(f"({n // 7}, {n % 7}, {SAME})" for n in range(count))
        table = f"CREATE TABLE t{count} (id INTEGER, line INTEGER, at TIMESTAMP, PRIMARY KEY (at, id, line))"
        options: dict[str, Any] = {"columns": ["id", "line"], "key": ["id", "line"], "batch_size": 20}
        source = database(table, f"INSERT INTO t{count} VALUES {rows}", table=f"t{count}", **options)
        counted = [0]

        def tick(counted: list[int] = counted) -> int:
            counted[0] += 1
            return 0

        @sa.event.listens_for(source._engine, "checkout")
        def watch(connection: Any, *_: Any, tick: Any = tick) -> None:
            connection.set_progress_handler(tick, 100)

        batches = list(source.read(Bounds(T0, True, NOW), None))
        steps[count] = counted[0]
        expected = [(n // 7, n % 7) for n in range(count)]
        assert [(record["id"], record["line"]) for record in records(batches)] == expected
        rest_of_it = records(list(source.read(Bounds(T0, True, NOW), batches[3].position)))
        assert [(record["id"], record["line"]) for record in rest_of_it] == expected[80:]
        source.close()
    assert steps[2000] < 2.5 * steps[1000]


def test_keys_that_only_the_database_finds_equal(database: Callable[..., DatabaseSource]) -> None:
    table = "CREATE TABLE orders (id TEXT COLLATE NOCASE, at TIMESTAMP)"
    source = database(table, f"INSERT INTO orders VALUES ('a',{SAME}), ('A',{SAME})", key=["id"], batch_size=1)
    with pytest.raises(SourceError, match="Paging would lose one"):
        read_all(source)


def test_more_precise_timestamps_than_python_has(
    database: Callable[..., DatabaseSource], monkeypatch: pytest.MonkeyPatch
) -> None:
    """SQLite as a stand-in for `datetime2(7)`: seven digits, compared by the database and cut by Python."""
    monkeypatch.setattr(DatabaseSource, "_choose_order_expression", lambda self: None)
    seven = "'2026-01-02 00:00:00.0000005'"
    assert read_all(database(CREATE, f"INSERT INTO orders VALUES (1,{seven})")) == [1]
    source = database(f"INSERT INTO orders VALUES (2,{seven}), (3,{seven}), (4,{seven})")
    with pytest.raises(SourceError, match="more precise in the database"):
        list(islice(source.read(ALL, None), 4))  # without the check this would go on forever
    source.close()


def test_an_integer_cursor_over_two_runs(database: Callable[..., DatabaseSource]) -> None:
    options: dict[str, Any] = {"cursor": "id", "cursor_type": "integer"}
    first = database(CREATE, f"INSERT INTO orders VALUES (9,{SAME}), (10,{SAME}), (11,{SAME})", **options)
    assert read_all(first, Bounds(0, True)) == [9, 10, 11]
    second = database(f"INSERT INTO orders VALUES (12,{SAME}), (100,{SAME}), (101,{SAME})", **options)
    assert read_all(second, Bounds(11, False)) == [12, 100, 101]
    with pytest.raises(ConfigError, match="10 sorts before 9"):
        database("CREATE TABLE words (id TEXT PRIMARY KEY)", table="words", **options)


def test_a_foreign_key_to_a_table_that_is_gone(database: Callable[..., DatabaseSource]) -> None:
    table = "CREATE TABLE orders (id INTEGER PRIMARY KEY, at TIMESTAMP, shop INTEGER REFERENCES gone (id))"
    assert read_all(database(table, f"INSERT INTO orders VALUES (1,{SAME},5)")) == [1]


def test_sqlite_numbers_keep_every_digit(database: Callable[..., DatabaseSource]) -> None:
    table = "CREATE TABLE orders (id INTEGER PRIMARY KEY, at TIMESTAMP, big NUMERIC, price NUMERIC(10,2))"
    rows = f"INSERT INTO orders VALUES (1,{SAME},9007199254740993,1.5)"
    source = database(table, rows, columns=["big", "price"])
    found = records(list(source.read(ALL, None)))[0]
    source.close()
    assert (str(found["big"]), str(found["price"])) == ("9007199254740993.0000000000", "1.50")


def test_a_wrong_query_is_tried_once_and_hides_values(
    database: Callable[..., DatabaseSource], monkeypatch: pytest.MonkeyPatch
) -> None:
    waits: list[float] = []
    source, tries = database(CREATE, sleep=waits.append), []

    def connect() -> Any:
        tries.append(1)
        raise (ValueError("hunter2") if len(tries) > 1 else sa.exc.OperationalError("SELECT", {}, Exception("no")))

    monkeypatch.setattr(source._engine, "connect", connect)
    with pytest.raises(SourceError, match="reading 'orders' failed: Exception: no"):
        source._rows(sa.select(sa.literal(1)))
    assert (len(tries), waits) == (1, [])
    with pytest.raises(SourceError, match="reading 'orders' failed: ValueError") as error:
        source._rows(sa.select(sa.literal(1)))
    assert "hunter2" not in str(error.value)
    source.close()


def test_a_database_url_that_needs_attention(
    database: Callable[..., DatabaseSource], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("DSN", "postgresql+psycopg://user:hun@ter2@localhost/db")
    with pytest.raises(ConfigError, match="write @ as %40") as error:
        database()
    assert "ter2" not in str(error.value)
    monkeypatch.setenv("DSN", "snowflake://account")
    with pytest.raises(ConfigError, match="does not know the database type in DSN"):
        database()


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


def test_a_file_newer_than_the_window_waits(tmp_path: Path) -> None:
    put(tmp_path / "a.csv", "id\n1\n", minute=1)
    put(tmp_path / "b.csv", "id\n2\n", minute=9)
    window = Bounds(T0, True, T0 + timedelta(minutes=5))
    assert records(list(files(tmp_path, "csv").read(window, None))) == [{"id": "1"}]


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


class Store:
    """A local folder that behaves like an object store where a test asks for it."""

    def __init__(self, source: ObjectStorageSource, **changes: Any) -> None:
        self.inner, self.changes, self.read = source._filesystem, changes, 0
        source._filesystem = self

    def __getattr__(self, name: str) -> Any:
        return getattr(self.inner, name)

    def find(self, path: str, detail: bool) -> dict[str, Any]:
        found: dict[str, Any] = self.inner.find(path, detail=detail)
        return {name: info | self.changes.get("listed", {}) for name, info in found.items()}

    def info(self, path: str) -> dict[str, Any]:
        info: dict[str, Any] = self.inner.info(path) | self.changes.get("single", {})
        return info


EXACT, WHOLE = T0 + timedelta(seconds=5, milliseconds=123), T0 + timedelta(seconds=5)


@pytest.mark.parametrize(
    ("listed", "single", "is_read"),
    [
        ({"LastModified": EXACT, "ETag": "a"}, {"LastModified": WHOLE, "ETag": '"a"'}, True),
        ({"LastModified": EXACT, "ETag": "a"}, {"LastModified": WHOLE, "ETag": "b"}, False),
        ({"LastModified": EXACT}, {"LastModified": WHOLE + timedelta(seconds=2)}, False),
        ({"LastModified": EXACT}, {"LastModified": EXACT + timedelta(milliseconds=1)}, False),
        ({"LastModified": EXACT}, {"LastModified": WHOLE, "size": 99}, False),
    ],
)
def test_a_store_that_lists_milliseconds(
    tmp_path: Path, listed: dict[str, Any], single: dict[str, Any], is_read: bool
) -> None:
    """MinIO lists 05.123 seconds and reports 05 for the single object. That file has not changed."""
    put(tmp_path / "a.csv", "id\n1\n")
    source = files(tmp_path, "csv")
    Store(source, listed=listed, single=single)
    assert records(list(source.read(ALL, None))) == ([{"id": "1"}] if is_read else [])


def test_missing_s3_credentials_are_a_source_error(tmp_path: Path) -> None:
    missing: type[Exception] = pytest.importorskip("botocore.exceptions").NoCredentialsError

    def refuse(*_: Any, **__: Any) -> None:
        raise missing

    put(tmp_path / "a.csv", "id\n1\n")
    for method, expected in (("find", "cannot list"), ("info", "cannot read"), ("open", "cannot read")):
        source = files(tmp_path, "csv")
        setattr(Store(source), method, refuse)
        with pytest.raises(SourceError, match=expected):
            list(source.read(ALL, None))
    source = files(tmp_path, "csv")
    del source._config
    with pytest.raises(AttributeError):
        source.plan(ALL, NOW)


def test_links_are_reported(tmp_path: Path, logs: list[Any]) -> None:
    put(tmp_path / "a.csv", "id\n1\n")
    source = files(tmp_path, "csv")
    Store(source, listed={"type": "other", "islink": True})
    assert source.plan(Bounds(T0, True), NOW) is None
    assert logs[0] == {"event": "links_are_not_followed", "count": 1, "url": str(tmp_path), "log_level": "warning"}


def parquet(path: Path, table: pa.Table, minute: int = 1, **options: Any) -> Path:
    pq.write_table(table, path, **options)
    return put(path, path.read_bytes(), minute)


def test_parquet_without_any_wanted_column_is_not_an_empty_file(tmp_path: Path) -> None:
    parquet(tmp_path / "a.parquet", pa.table({"ID": [1, 2]}))
    with pytest.raises(SourceError, match="has none of the columns id; it has ID"):
        list(files(tmp_path, "parquet").read(ALL, None))
    parquet(tmp_path / "a.parquet", pa.table({"ID": pa.array([], pa.int64())}), minute=3)
    batches = list(files(tmp_path, "parquet").read(ALL, None))
    assert [(list(batch.records), batch.high) for batch in batches] == [([], T0 + timedelta(minutes=3))]


def test_a_parquet_column_may_contain_a_dot(tmp_path: Path) -> None:
    parquet(tmp_path / "in.parquet", pa.table({"a.b": ["x"]}))
    definition = pipeline(
        source={"type": "object_storage", "url": str(tmp_path / "in.parquet"), "format": "parquet"},
        cursor={"initial": "2026-01-01T00:00:00Z"},
        columns={"order_id": {"type": "string", "path": "a.b"}},
        key=[],
        destination={"type": "object_storage", "url": str(tmp_path / "out")},
    )
    run_pipeline(definition, checkpoints=MemoryCheckpoints(), now=NOW)
    assert ids(tmp_path / "out") == {"x": 1}


def test_parquet_is_read_one_row_group_at_a_time(tmp_path: Path) -> None:
    text = [os.urandom(500).hex() for _ in range(2000)]
    path = parquet(tmp_path / "a.parquet", pa.table({"id": text}), row_group_size=100, compression="none")
    source, sizes = files(tmp_path, "parquet"), list[int]()
    store = Store(source)

    class Counting:
        def __init__(self, file: Any) -> None:
            self.file = file

        def __getattr__(self, name: str) -> Any:
            return getattr(self.file, name)

        def __enter__(self) -> "Counting":
            return self

        def __exit__(self, *_: object) -> None:
            self.file.close()

        def read(self, size: int = -1) -> bytes:
            data: bytes = self.file.read(size)
            sizes.append(len(data))
            return data

    store.open = lambda *args, **options: Counting(store.inner.open(*args, **options))  # type: ignore[attr-defined]
    batches = source.read(ALL, None)
    next(batches)
    assert sum(sizes) < path.stat().st_size / 4
    assert sum(len(batch.records) for batch in batches) == 1998


def test_a_parquet_value_python_cannot_hold(tmp_path: Path) -> None:
    parquet(tmp_path / "a.parquet", pa.table({"id": pa.array([1], pa.time64("ns"))}))
    with pytest.raises(SourceError, match=r"cannot read .*a.parquet: ValueError"):
        list(files(tmp_path, "parquet").read(ALL, None))


def test_a_long_csv_field(tmp_path: Path) -> None:
    before = csv.field_size_limit(131_072)
    try:
        put(tmp_path / "a.csv", f"id\n{'x' * 200_000}\n")
        assert len(records(list(files(tmp_path, "csv").read(ALL, None)))[0]["id"]) == 200_000
        csv.field_size_limit(10**8)
        files(tmp_path, "csv")
        assert csv.field_size_limit() == 10**8, "a higher limit of the host program stays"
    finally:
        csv.field_size_limit(before)


def test_a_number_beyond_decimal_spoils_only_its_record(tmp_path: Path) -> None:
    put(tmp_path / "a.jsonl", '{"id": 1e99999999999999999999}\n{"id": 2}\n')
    assert records(list(files(tmp_path, "jsonl").read(ALL, None))) == [{"id": "1e99999999999999999999"}, {"id": 2}]


@pytest.mark.parametrize(("min_age", "overlap"), [("PT10M", "PT0S"), ("PT2S", "PT10M")])
def test_a_file_that_appears_late(tmp_path: Path, min_age: str, overlap: str) -> None:
    """S3 dates a slow upload from its start. It appears behind a file that was already read."""
    definition = pipeline(
        source={"type": "object_storage", "url": str(tmp_path / "in"), "format": "csv", "min_age": min_age},
        cursor={"initial": "2026-01-01T00:00:00Z", "overlap": overlap},
        columns={"order_id": "string"},
        destination={"type": "object_storage", "url": str(tmp_path / "out")},
    )
    store = MemoryCheckpoints()
    put(tmp_path / "in" / "quick.csv", "order_id\nquick\n", minute=6)
    run_pipeline(definition, checkpoints=store, now=T0 + timedelta(minutes=7))
    put(tmp_path / "in" / "slow.csv", "order_id\nslow\n", minute=1)
    run_pipeline(definition, checkpoints=store, now=T0 + timedelta(minutes=30))
    found = ids(tmp_path / "out")
    assert found["slow"] == 1
    assert found["quick"] == (1 if overlap == "PT0S" else 2)
