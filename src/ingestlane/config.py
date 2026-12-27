"""The YAML definition as strict, typed models. A typo is an error here, never a silent default."""

import os
import re
from collections.abc import Hashable
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Annotated, Any, ClassVar, Literal, Self
from urllib.parse import urlsplit

import yaml
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    SecretStr,
    SerializeAsAny,
    ValidationError,
    field_validator,
    model_validator,
)

from ingestlane.errors import ConfigError
from ingestlane.model import CursorValue

PIPELINE_NAME = r"^[a-z][a-z0-9_]*$"
RESERVED_PREFIX = "_ingestlane_"
WINDOW_FOLDER = "ingest_window"
SHORT_WAIT = timedelta(minutes=1)

_DECIMAL = re.compile(r"decimal(?:\((\d{1,2}),\s*(\d{1,2})\))?", re.ASCII)
_INTEGER = re.compile(r"[+-]?\d{1,19}", re.ASCII)
_PASTED_TOKEN = re.compile(
    r"(?:gh[opsur]_|[srp]k_(?:live|test)_|whsec_|hf_|npm_|shp(?:at|ca|pa|ss)_|dop_v1_)[A-Za-z0-9]{16,}"
    r"|github_pat_[A-Za-z0-9]{16,}_[A-Za-z0-9]{16,}|A[KS]IA[A-Z0-9]{16}",
    re.ASCII,
)
"""Tokens that are also legal variable names. An error message would repeat the name, and so the token."""


class Strict(BaseModel):
    """`hide_input_in_errors` matters: a token pasted into the wrong field must not be echoed back."""

    model_config = ConfigDict(extra="forbid", frozen=True, hide_input_in_errors=True)


class SecretRef(Strict):
    """The name of an environment variable, never the secret itself."""

    env: Annotated[str, Field(pattern=r"^[A-Za-z_][A-Za-z0-9_]*$", max_length=128)]

    @field_validator("env")
    @classmethod
    def _not_the_secret(cls, value: str) -> str:
        if _PASTED_TOKEN.fullmatch(value):
            raise ValueError("looks like the secret itself; write the name of the variable that holds it")
        return value

    def resolve(self) -> SecretStr:
        value = os.environ.get(self.env, "").strip()  # a trailing newline from a mounted file is common
        if not value:
            raise ConfigError(f"environment variable {self.env} is not set or empty")
        return SecretStr(value)

    @property
    def is_set(self) -> bool:
        return bool(os.environ.get(self.env, "").strip())


class ColumnSpec(Strict):
    type: str
    required: bool = False
    path: str | None = None
    """Dotted path for a nested value. Defaults to the column name."""

    @field_validator("type")
    @classmethod
    def _known_type(cls, value: str) -> str:
        if value in {"string", "integer", "boolean", "timestamp"}:
            return value
        match = _DECIMAL.fullmatch(value)
        if match is None:
            raise ValueError("must be string, integer, decimal, decimal(p,s), boolean or timestamp")
        precision, scale = int(match[1] or 38), int(match[2] or 9)
        if not 1 <= precision <= 38 or scale > precision:
            raise ValueError("decimal(p,s) needs 1 <= p <= 38 and s <= p")
        return value

    @property
    def decimal_size(self) -> tuple[int, int] | None:
        """Precision and scale, or None for other types."""
        match = _DECIMAL.fullmatch(self.type)
        return None if match is None else (int(match[1] or 38), int(match[2] or 9))


class Cursor(Strict):
    field: str | None = None
    initial: str
    overlap: timedelta = timedelta(0)

    @field_validator("initial", mode="before")
    @classmethod
    def _text(cls, value: object) -> object:
        # YAML turns an unquoted timestamp into a datetime and an unquoted number into an int.
        if isinstance(value, date):
            return value.isoformat()
        if isinstance(value, int) and not isinstance(value, bool):
            return str(value)
        return value

    @field_validator("overlap")
    @classmethod
    def _not_negative(cls, value: timedelta) -> timedelta:
        if value < timedelta(0):
            raise ValueError("must not be negative")
        return value


class RejectPolicy(Strict):
    """Stop, instead of moving on, when most of a batch, or of the window so far, is invalid."""

    max_fraction: Annotated[float, Field(ge=0, le=1)] = 0.5
    min_records: Annotated[int, Field(ge=1)] = 20
    """Fewer records than this never trip the limit."""


class DestinationConfig(Strict):
    type: Literal["object_storage"]
    url: Annotated[str, Field(min_length=1)]

    @field_validator("url")
    @classmethod
    def _no_credentials(cls, value: str) -> str:
        return reject_credentials(value)


class SourceConfig(Strict):
    """Base for connector settings. A connector may use any other Pydantic model with the same attributes."""

    identity: ClassVar[tuple[str, ...] | None] = None
    """Fields that decide which data is read. Changing one makes an existing checkpoint meaningless. None: all."""
    cursor_in_records: ClassVar[bool] = True
    """False if the cursor is not a field of the record, for example a file's modification time."""

    type: str

    def check(self, pipeline: "Pipeline[Any]") -> None:
        """Raise ValueError if the rest of the pipeline does not fit this source."""

    def warnings(self) -> list[str]:
        return []


class Pipeline[S: SourceConfig](Strict):
    name: Annotated[str, Field(pattern=PIPELINE_NAME, max_length=100)]
    schedule: str | None = None
    """Information for your scheduler. This library does not run a clock."""
    source: SerializeAsAny[S]
    cursor: Cursor
    key: tuple[str, ...] = ()
    """Columns that identify a record. The warehouse merges on them."""
    columns: Annotated[dict[str, ColumnSpec], Field(min_length=1)]
    rejects: RejectPolicy = RejectPolicy()
    destination: DestinationConfig

    @field_validator("schedule")
    @classmethod
    def _cron(cls, value: str | None) -> str | None:
        if value is not None and len(value.split()) != 5:
            raise ValueError("must be a cron expression with five fields")
        return value

    @field_validator("columns", mode="before")
    @classmethod
    def _short_form(cls, value: object) -> object:
        """Accept `amount: decimal` as well as `amount: {type: decimal, required: true}`."""
        if not isinstance(value, dict):
            return value
        for name in value:
            if not isinstance(name, str):
                raise ValueError(
                    f"column name {name!r} is not text; quote it, "
                    "because YAML reads no, yes, on and off as booleans"
                )
        return {name: {"type": spec} if isinstance(spec, str) else spec for name, spec in value.items()}

    @field_validator("columns")
    @classmethod
    def _column_names(cls, value: dict[str, ColumnSpec]) -> dict[str, ColumnSpec]:
        seen: dict[str, str] = {}
        for name in value:
            if not name.strip():
                raise ValueError("a column name is empty")
            if name.lower().startswith(RESERVED_PREFIX) or name.lower() == WINDOW_FOLDER:
                raise ValueError(f"column name {name!r} is reserved")
            if name.lower() in seen:
                raise ValueError(f"columns {seen[name.lower()]!r} and {name!r} differ only in case")
            seen[name.lower()] = name
        return value

    @model_validator(mode="after")
    def _consistent(self) -> Self:
        for name in self.key:
            if name not in self.columns:
                raise ValueError(f"key column {name!r} is not listed in columns")
        if len(set(self.key)) != len(self.key):
            raise ValueError("key lists a column twice")
        field = self.cursor.field
        if self.source.cursor_in_records:
            if field is None:
                raise ValueError("cursor.field is required for this source")
            if field not in self.columns:
                raise ValueError(f"cursor.field {field!r} is not listed in columns")
            if self.columns[field].type not in {"timestamp", "integer"}:
                raise ValueError(f"cursor.field {field!r} must be a timestamp or integer column")
        elif field is not None:
            raise ValueError("cursor.field is not used here: the cursor of this source is not a column")
        if self.cursor_type == "integer" and self.cursor.overlap:
            raise ValueError("cursor.overlap is a duration, so it needs a timestamp cursor")
        _ = self.initial_cursor
        self.source.check(self)
        return self

    @property
    def cursor_type(self) -> Literal["timestamp", "integer"]:
        if self.cursor.field is not None and self.columns[self.cursor.field].type == "integer":
            return "integer"
        return "timestamp"

    @property
    def initial_cursor(self) -> CursorValue:
        text = self.cursor.initial
        if self.cursor_type == "integer":
            if not _INTEGER.fullmatch(text):
                raise ValueError("cursor.initial must be a whole number, like the cursor column")
            return int(text)
        try:
            value = datetime.fromisoformat(text)
        except ValueError:
            raise ValueError("cursor.initial must be a timestamp such as 2026-01-01T00:00:00Z") from None
        if value.tzinfo is None:
            raise ValueError("cursor.initial has no time zone; add Z for UTC")
        try:
            return value.astimezone(UTC)
        except OverflowError:
            raise ValueError("cursor.initial is out of range") from None

    def warnings(self) -> list[str]:
        """Legal settings that are often a mistake."""
        found = []
        if self.cursor_type == "timestamp" and self.source.cursor_in_records and not self.cursor.overlap:
            found.append(
                "cursor.overlap is 0: a record that appears late with an older timestamp will be missed. "
                "Set an overlap and merge by key in the warehouse"
            )
        if self.cursor_type == "integer":
            found.append(
                "the cursor is an integer: a row that is committed late with a lower number will be missed. "
                "Prefer a timestamp cursor with an overlap if several writers insert at the same time"
            )
        wait = getattr(self.source, "min_age", None)  # only a source that follows files has one
        if isinstance(wait, timedelta) and wait < SHORT_WAIT and not self.cursor.overlap:
            found.append(
                f"source.min_age is {wait.total_seconds():g} seconds and cursor.overlap is 0: a file that becomes "
                "visible later than a newer one will be missed. Make min_age longer than your slowest upload, "
                "or set an overlap and merge by key in the warehouse"
            )
        if self.cursor.overlap and not self.key:
            found.append("cursor.overlap repeats records on purpose, but no key is set to merge them by")
        return found + self.source.warnings()


def reject_credentials(url: str) -> str:
    """Refuse `scheme://user:password@host`, because definitions are committed to version control."""
    try:
        parts = urlsplit(url)
        found = parts.username is not None or parts.password is not None
    except ValueError:
        raise ValueError("is not a valid URL") from None
    if found:
        raise ValueError("must not contain a user name or password; use an environment variable")
    return url


class _UniqueKeyLoader(yaml.SafeLoader):
    """`safe_load` that refuses a repeated key. Plain YAML silently keeps the last one."""

    def construct_mapping(self, node: yaml.MappingNode, deep: bool = False) -> dict[Hashable, Any]:
        seen: set[object] = set()
        for key_node, _ in node.value:
            if key_node.tag == "tag:yaml.org,2002:merge":
                continue
            key = self.construct_object(key_node, deep=True)
            if not isinstance(key, Hashable):
                raise yaml.constructor.ConstructorError(
                    None, None, "a key must be plain text", key_node.start_mark
                )
            if key in seen:
                raise yaml.constructor.ConstructorError(
                    None, None, f"key {key!r} appears twice", key_node.start_mark
                )
            seen.add(key)
        return super().construct_mapping(node, deep)


def _read_yaml(path: Path) -> dict[str, Any]:
    try:
        raw = yaml.load(path.read_text(encoding="utf-8-sig"), Loader=_UniqueKeyLoader)  # noqa: S506 - a SafeLoader
    except OSError as exc:
        raise ConfigError(f"cannot read {path}: {exc.strerror}") from exc
    except UnicodeDecodeError as exc:
        raise ConfigError(f"{path} is not UTF-8 text") from exc
    except yaml.MarkedYAMLError as exc:
        where = f" at line {exc.problem_mark.line + 1}" if exc.problem_mark else ""
        raise ConfigError(f"{path} is not valid YAML{where}: {exc.problem}") from exc
    except (yaml.YAMLError, ValueError) as exc:  # ValueError: an impossible date such as 2026-02-30
        raise ConfigError(f"{path} is not valid YAML") from exc
    if not isinstance(raw, dict):
        raise ConfigError(f"{path} must contain a mapping, not {type(raw).__name__}")
    return raw


def parse_pipeline(raw: dict[str, Any], origin: str = "definition") -> Pipeline[Any]:
    """Validate a definition. The source type picks the connector, and the connector brings its own model."""
    from ingestlane.registry import load_connector

    source = raw.get("source")
    kind = source.get("type") if isinstance(source, dict) else None
    if not isinstance(kind, str):
        raise ConfigError(f"{origin} is not valid:\n  source.type: is required")
    model = load_connector(kind).config_model
    try:
        return Pipeline[model].model_validate(raw)  # type: ignore[valid-type]
    except ValidationError as exc:
        errors = exc.errors(include_input=False, include_url=False, include_context=False)
        lines = [
            f"  {'.'.join(map(str, e['loc'])) or 'pipeline'}: {e['msg'].removeprefix('Value error, ')}"
            for e in errors
        ]
        raise ConfigError(f"{origin} is not valid:\n" + "\n".join(lines)) from None


def load_pipeline(path: str | Path) -> Pipeline[Any]:
    path = Path(path)
    return parse_pipeline(_read_yaml(path), str(path))
