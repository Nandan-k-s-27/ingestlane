from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any, ClassVar, Literal

import pytest

from ingestlane.config import SecretRef, SourceConfig, load_pipeline, parse_pipeline
from ingestlane.errors import ConfigError
from ingestlane.registry import load_connector
from ingestlane.runner import fingerprint
from tests.support import definition, pipeline

REST = {"type": "rest", "base_url": "https://partner.example.com", "path": "/v1/orders"}
FILES = {"type": "object_storage", "url": "s3://raw/orders", "format": "csv"}


def problem(**changes: Any) -> str:
    with pytest.raises(ConfigError) as error:
        pipeline(**changes)
    return str(error.value)


def write(tmp_path: Path, text: str) -> Path:
    path = tmp_path / "pipeline.yml"
    path.write_text(text, encoding="utf-8")
    return path


def test_the_example_is_valid(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("PARTNER_API_TOKEN", "x")
    loaded = load_pipeline("examples/partner_orders.yml")
    assert loaded.name == "partner_orders"
    assert loaded.initial_cursor == datetime(2026, 1, 1, tzinfo=UTC)


def test_a_typo_names_the_field() -> None:
    message = problem(source=REST | {"rate_limits": {"requests": 1}})
    assert "source.rate_limits: Extra inputs are not permitted" in message


@pytest.mark.parametrize(
    ("changes", "expected"),
    [
        ({"name": "Orders"}, "name"),
        ({"name": "../orders"}, "name"),
        ({"schedule": "every day"}, "five fields"),
        ({"key": ["id"]}, "key column 'id'"),
        ({"key": ["order_id", "order_id"]}, "twice"),
        ({"cursor": {"field": "created", "initial": "2026-01-01T00:00:00Z"}}, "'created' is not listed"),
        ({"cursor": {"field": "order_id", "initial": "1"}}, "must be a timestamp or integer"),
        ({"cursor": {"initial": "2026-01-01T00:00:00Z"}}, "cursor.field is required"),
        ({"cursor": {"field": "updated_at", "initial": "2026-01-01T00:00:00"}}, "no time zone"),
        ({"cursor": {"field": "updated_at", "initial": "yesterday"}}, "must be a timestamp"),
        ({"cursor": {"field": "updated_at", "initial": "0001-01-01T00:00:00+14:00"}}, "out of range"),
        ({"cursor": {"field": "updated_at", "initial": "2026-01-01T00:00:00Z", "overlap": "-PT1M"}}, "negative"),
        ({"columns": {}}, "columns"),
        ({"columns": {"a": "float"}}, "must be string, integer, decimal"),
        ({"columns": {"a": "decimal(39,2)"}}, "decimal(p,s)"),
        ({"columns": {"a": "decimal(4,5)"}}, "decimal(p,s)"),
        ({"columns": {"ID": "string", "id": "string"}}, "differ only in case"),
        ({"columns": {"_ingestlane_batch_id": "string"}}, "reserved"),
        ({"columns": {"ingest_window": "string"}}, "reserved"),
        ({"columns": {" ": "string"}}, "empty"),
        ({"columns": {False: "string"}}, "quote it"),
        ({"destination": {"type": "object_storage", "url": "s3://key:secret@bucket"}}, "user name or password"),
        ({"source": REST | {"base_url": "https://u:p@example.com"}}, "user name or password"),
        ({"source": REST | {"base_url": "https://example.com?key=1"}}, "use params"),
        ({"source": REST | {"path": "/orders?limit=5"}}, "path only"),
        ({"source": REST | {"params": {"api_key": "abc"}}}, "looks like a secret"),
        ({"source": REST | {"params": {"cursor": "abc"}}}, "set twice"),
        ({"source": REST | {"since_param": "since", "until_param": "since"}}, "set twice"),
        ({"source": REST | {"rate_limit": {"requests": 0}}}, "source.rate_limit.requests"),
        ({"source": {"type": "ftp"}}, "unknown source type 'ftp'; available: database, object_storage, rest"),
        ({"source": {}}, "source.type: is required"),
        ({"source": FILES}, "cursor.field is not used here"),
    ],
)
def test_mistakes_are_explained(changes: dict[str, Any], expected: str) -> None:
    assert expected in problem(**changes)


def test_integer_cursor() -> None:
    columns = {"order_id": "integer"}
    loaded = pipeline(columns=columns, cursor={"field": "order_id", "initial": 0})
    assert loaded.initial_cursor == 0
    assert "whole number" in problem(columns=columns, cursor={"field": "order_id", "initial": "0.5"})
    overlapping = {"field": "order_id", "initial": 0, "overlap": "PT1M"}
    assert "needs a timestamp cursor" in problem(columns=columns, cursor=overlapping)


def test_a_pipeline_must_not_read_its_own_output() -> None:
    changes = {
        "source": FILES,
        "cursor": {"initial": "2026-01-01T00:00:00Z"},
        "destination": {"type": "object_storage", "url": "s3://raw/orders/clean"},
    }
    assert "read its own output" in problem(**changes)
    assert pipeline(**changes | {"destination": {"type": "object_storage", "url": "s3://raw/orders_clean"}})


def test_database_columns_have_no_path() -> None:
    source = {"type": "database", "dsn": {"env": "DSN"}, "table": "orders"}
    columns = {"order_id": {"type": "string", "path": "a.b"}, "updated_at": "timestamp"}
    assert "path is not supported" in problem(source=source, columns=columns)


@pytest.mark.parametrize(
    ("source", "destination", "refused"),
    [
        ("./data", "data/out", True),
        ("data", "./data/out", True),
        ("data", "other/../data/out", True),
        ("data/", str(Path("data/out").absolute()), True),
        ("data", "data", True),
        ("./data/*/*.parquet", "data", True),
        ("./data/**", "data/out", True),
        ("data", "data_out", False),
        ("./data", "data/_out", False),
        ("*.csv", "landing", False),
        ("s3://raw/orders", "orders", False),
    ],
)
def test_the_same_folder_spelled_differently(source: str, destination: str, refused: bool) -> None:
    changes = {
        "source": FILES | {"url": source},
        "cursor": {"initial": "2026-01-01T00:00:00Z"},
        "destination": {"type": "object_storage", "url": destination},
    }
    if refused:
        assert "read its own output" in problem(**changes)
    else:
        pipeline(**changes)


@pytest.mark.parametrize(
    "pasted",
    [
        "sk-live-51Habc",
        {"env": "sk-live-51Habc"},
        {"env": "ghp_" + "51Habc" * 6},  # built from parts, so that no secret scanner takes it for a real one
        {"env": "sk_live_" + "51Habc" * 4},
        {"env": "AKIA" + "51HABC" * 2 + "51HA"},
    ],
)
def test_a_pasted_secret_is_refused_and_not_repeated(pasted: object) -> None:
    message = problem(source=REST | {"token": pasted})
    assert "source.token" in message
    assert "51habc" not in message.lower()


def test_secret_reference(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SOME_TOKEN", "abc\n")
    secret = SecretRef(env="SOME_TOKEN").resolve()
    assert secret.get_secret_value() == "abc"
    assert "abc" not in repr(secret)
    for name in (
        "npm_config_registry_token",
        "hf_inference_api_token",
        "ghp_token",
        "github_pat_for_reading_issues",
    ):
        assert SecretRef(env=name).env == name
    monkeypatch.setenv("SOME_TOKEN", " ")
    with pytest.raises(ConfigError, match="SOME_TOKEN is not set or empty"):
        SecretRef(env="SOME_TOKEN").resolve()


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("name: a\nname: b\n", "line 2: key 'name' appears twice"),
        ("a: [1", "is not valid YAML"),
        ("- 1\n", "must contain a mapping, not list"),
        ("", "must contain a mapping, not NoneType"),
        ("a: 2026-02-30\n", "is not valid YAML"),
        ("? [a, b]\n: 1\n", "is not valid"),
        ("!!python/object/apply:os.system ['echo hi']", "is not valid YAML"),
    ],
)
def test_bad_yaml(tmp_path: Path, text: str, expected: str) -> None:
    with pytest.raises(ConfigError) as error:
        load_pipeline(write(tmp_path, text))
    assert expected in str(error.value)


def test_unreadable_files(tmp_path: Path) -> None:
    with pytest.raises(ConfigError, match="cannot read"):
        load_pipeline(tmp_path / "absent.yml")
    (tmp_path / "latin.yml").write_bytes(b"name: caf\xe9")
    with pytest.raises(ConfigError, match="not UTF-8"):
        load_pipeline(tmp_path / "latin.yml")


def test_yaml_merge_keys_and_unquoted_timestamps(tmp_path: Path) -> None:
    text = """
base: &base {type: string}
name: orders
"""
    with pytest.raises(ConfigError, match="base: Extra inputs"):
        load_pipeline(write(tmp_path, text + "source: {type: rest, base_url: 'https://x.example'}\n"))
    path = write(
        tmp_path,
        """
name: orders
source: {type: rest, base_url: "https://x.example"}
cursor: {field: at, initial: 2026-01-01T02:00:00+02:00}
columns:
  at: &at {type: timestamp}
  other: {<<: *at, required: true}
destination: {type: object_storage, url: out}
""",
    )
    loaded = load_pipeline(path)
    assert loaded.initial_cursor == datetime(2026, 1, 1, tzinfo=UTC)
    assert loaded.columns["other"].required


def test_warnings() -> None:
    assert any("overlap is 0" in text for text in pipeline().warnings())
    risky = pipeline(
        source=REST | {"base_url": "http://x.example", "token": {"env": "NOT_SET_ANYWHERE"}, "since_param": None},
        cursor={"field": "updated_at", "initial": "2026-01-01T00:00:00Z", "overlap": "PT5M"},
        key=[],
    )
    text = "\n".join(risky.warnings())
    for part in ("no key is set", "travels unencrypted", "downloads everything", "NOT_SET_ANYWHERE is not set"):
        assert part in text


def test_warnings_for_files_and_integer_cursors() -> None:
    def text(**changes: Any) -> str:
        return "\n".join(pipeline(**changes).warnings())

    start = "2026-01-01T00:00:00Z"
    assert "longer than your slowest upload" in text(source=FILES, cursor={"initial": start})
    assert "slowest upload" not in text(source=FILES, cursor={"initial": start, "overlap": "PT1H"})
    assert "slowest upload" not in text(source=FILES | {"min_age": "PT1H"}, cursor={"initial": start})
    numbers = {"columns": {"order_id": "integer"}, "cursor": {"field": "order_id", "initial": 0}}
    assert "committed late with a lower number" in text(**numbers)
    assert "committed late" not in text()
    secret = REST | {"base_url": "http://x.example", "params": {"sig": {"env": "S"}}}
    assert "params.sig travels unencrypted" in text(source=secret)


SECRETS = (
    "token access_token api_key apikey X-Api-Key key sig signature password passwd pwd secret client_secret auth"
)
SECRETS += " authorization oauth_token access_key session_id sessionid credential credentials appid"
HARMLESS = "author authority max_tokens tokens_per_page keyword sort_key monkey sigma design page limit key_type"


@pytest.mark.parametrize(
    ("name", "secret"), [(n, True) for n in SECRETS.split()] + [(n, False) for n in HARMLESS.split()]
)
def test_names_of_secret_parameters(name: str, secret: bool) -> None:
    source = REST | {"params": {name: "abc"}}
    if secret:
        assert "looks like a secret" in problem(source=source)
    else:
        pipeline(source=source)


def test_fingerprint_follows_the_data_not_the_speed() -> None:
    base = fingerprint(pipeline())
    assert fingerprint(pipeline(source=REST | {"rate_limit": {"requests": 99}})) == base
    assert fingerprint(pipeline(source=REST | {"path": "/v2/orders"})) != base
    assert fingerprint(pipeline(key=[])) != base
    columns = {"order_id": "string", "updated_at": "timestamp", "created_at": "timestamp"}
    start = "2026-01-01T00:00:00Z"
    assert fingerprint(pipeline(columns=columns)) == base
    assert fingerprint(pipeline(columns=columns, cursor={"field": "created_at", "initial": start})) != base
    nested = columns | {"updated_at": {"type": "timestamp", "path": "meta.updated_at"}}
    assert fingerprint(pipeline(columns=nested)) != base
    same = columns | {"updated_at": {"type": "timestamp", "path": "updated_at"}}
    assert fingerprint(pipeline(columns=same)) == base


def test_a_connector_that_names_no_identity_gets_all_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    from ingestlane import registry

    class Forgetful(SourceConfig):
        type: Literal["x"]
        account: str = "a"

    class Speed(Forgetful):
        identity: ClassVar[tuple[str, ...]] = ()

    class Typo(Forgetful):
        identity: ClassVar[tuple[str, ...]] = ("acount",)

    def prints(model: type[SourceConfig]) -> set[str]:
        class Plugin:
            config_model = model
            create = None

        point = SimpleNamespace(value="x", load=lambda: Plugin)
        monkeypatch.setattr(registry, "available", lambda: {"x": [point]})
        return {fingerprint(pipeline(source={"type": "x", "account": name})) for name in "ab"}

    assert len(prints(Forgetful)) == 2
    assert len(prints(Speed)) == 1
    with pytest.raises(ConfigError, match="lists acount in identity"):
        prints(Typo)

    class Dynamic(Forgetful):
        @property
        def identity(self) -> tuple[str, ...]:  # type: ignore[override]
            return ("account",)

    assert len(prints(Dynamic)) == 2


def test_registry_rejects_a_broken_or_ambiguous_plugin(monkeypatch: pytest.MonkeyPatch) -> None:
    from importlib.metadata import EntryPoint

    from ingestlane import registry

    def points(*values: str) -> None:
        found = {"x": [EntryPoint("x", value, registry.GROUP) for value in values]}
        monkeypatch.setattr(registry, "available", lambda: found)

    points("json:loads", "json:dumps")
    with pytest.raises(ConfigError, match="more than once"):
        load_connector("x")
    points("no_such_module:Thing")
    with pytest.raises(ConfigError, match="could not be imported"):
        load_connector("x")
    points("json:loads")
    with pytest.raises(ConfigError, match="must have config_model and create"):
        load_connector("x")


def test_parse_reports_the_origin() -> None:
    with pytest.raises(ConfigError, match=r"^here is not valid"):
        parse_pipeline(definition(name=1), "here")
