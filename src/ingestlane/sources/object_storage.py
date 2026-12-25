"""Parquet, CSV and JSON Lines files on a local disk or in an object store.

The cursor is the file's modification time. A file is treated as finished once it is `min_age` old, and a file
that is replaced later is read again as new data.
"""

import csv
import json
from collections.abc import Generator, Iterator
from contextlib import closing
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from itertools import batched, islice
from typing import Annotated, Any, ClassVar, Literal

import pyarrow as pa
import pyarrow.parquet as pq
import structlog
from pydantic import Field, field_validator

from ingestlane.codec import decode, encode
from ingestlane.config import Pipeline, SourceConfig, reject_credentials
from ingestlane.errors import SourceError
from ingestlane.model import Batch, Bounds, Malformed, Position, Record
from ingestlane.storage import open_filesystem

log = structlog.get_logger("ingestlane")

_GLOB = frozenset("*?[")
_MODIFIED = ("LastModified", "mtime", "last_modified", "updated", "created")
"""Where the different fsspec filesystems put the modification time."""
_RAW_LIMIT = 10_000


class ObjectStorageConfig(SourceConfig):
    identity: ClassVar[tuple[str, ...]] = ("url", "format")
    cursor_in_records: ClassVar[bool] = False

    type: Literal["object_storage"]
    url: Annotated[str, Field(min_length=1)]
    """A file, a folder (read recursively) or a pattern such as s3://bucket/orders/*.csv."""
    format: Literal["parquet", "csv", "jsonl"]
    batch_size: Annotated[int, Field(gt=0, le=100_000)] = 10_000
    min_age: timedelta = timedelta(seconds=2)
    """Leave newer files for the next run: they may still be growing, and S3 rounds times to a second."""

    @field_validator("url")
    @classmethod
    def _no_credentials(cls, value: str) -> str:
        return reject_credentials(value)

    @field_validator("min_age")
    @classmethod
    def _not_negative(cls, value: timedelta) -> timedelta:
        if value < timedelta(0):
            raise ValueError("must not be negative")
        return value

    def check(self, pipeline: Pipeline[Any]) -> None:
        here = min((self.url.split(char)[0] for char in _GLOB), key=len).rstrip("/") + "/"
        there = pipeline.destination.url.rstrip("/") + "/"
        if there.startswith(here):
            raise ValueError("destination.url is inside source.url, so the pipeline would read its own output")


@dataclass(frozen=True, slots=True, order=True)
class _File:
    modified: datetime
    path: str
    size: int


class ObjectStorageSource:
    config_model: ClassVar[type[SourceConfig]] = ObjectStorageConfig

    def __init__(self, config: ObjectStorageConfig, fields: tuple[str, ...]) -> None:
        self._config = config
        self._fields = fields
        self._filesystem, self._path = open_filesystem(config.url)

    @classmethod
    def create(cls, pipeline: Pipeline[Any]) -> "ObjectStorageSource":
        roots = (
            (spec.path or name).split(".")[0] if spec.path else name for name, spec in pipeline.columns.items()
        )
        return cls(pipeline.source, tuple(dict.fromkeys(roots)))

    def close(self) -> None:
        """Nothing to release: every file is closed as soon as it has been read."""

    def plan(self, bounds: Bounds, now: datetime) -> Bounds | None:
        files = self._list()
        if not files:
            log.warning("no_files_found", url=self._config.url)
        settled = now - self._config.min_age
        new = [file.modified for file in files if not bounds.is_before(file.modified) and file.modified <= settled]
        waiting = sum(file.modified > settled for file in files)
        if waiting:
            log.info("files_too_new", count=waiting)
        return Bounds(bounds.lower, bounds.lower_inclusive, max(new)) if new else None

    def read(self, bounds: Bounds, position: Position | None) -> Iterator[Batch]:
        after: tuple[datetime, str] | None = None
        done = 0
        if position is not None:
            after, done = (decode(position["modified"]), position["path"]), position["rows"]
        for file in self._list():
            if bounds.is_before(file.modified) or bounds.is_after(file.modified):
                continue
            here = (file.modified, file.path)
            if after is not None and here < after:
                continue
            skip = done if here == after else 0
            if not self._unchanged(file):
                # Its new modification time puts it in the next window.
                log.warning("file_changed_since_listing", path=file.path)
                continue
            rows = skip
            with closing(self._batches(file, skip)) as chunks:
                for records in chunks:
                    rows += len(records)
                    yield Batch(records, _position(file, rows), high=file.modified)
            if rows == 0:
                yield Batch([], _position(file, 0), high=file.modified)  # an empty file moves the cursor too

    def _list(self) -> list[_File]:
        self._filesystem.invalidate_cache()
        try:
            if _GLOB & set(self._path):
                found = self._filesystem.glob(self._path, detail=True)
            else:
                found = self._filesystem.find(self._path, detail=True)
        except FileNotFoundError:
            return []
        except OSError as exc:
            raise SourceError(f"cannot list {self._config.url}: {exc}") from exc
        # Names such as _SUCCESS, _temporary/… and .part belong to the tool that wrote the files. Only look below
        # the folder that was asked for: the folder itself may have any name.
        base = len(self._path.split("/")) if not _GLOB & set(self._path) else self._literal_depth()
        files = [
            _File(_modified(info), path, int(info.get("size") or 0))
            for path, info in found.items()
            if info["type"] == "file" and not any(part.startswith(("_", ".")) for part in path.split("/")[base:])
        ]
        return sorted(files)

    def _literal_depth(self) -> int:
        """How many folders of a pattern contain no wildcard."""
        parts = self._path.split("/")
        return next(i for i, part in enumerate(parts) if _GLOB & set(part))

    def _unchanged(self, file: _File) -> bool:
        try:
            self._filesystem.invalidate_cache()
            info = self._filesystem.info(file.path)
        except FileNotFoundError:
            return False
        return _modified(info) == file.modified and int(info.get("size") or 0) == file.size

    def _batches(self, file: _File, skip: int) -> Generator[list[Record | Malformed]]:
        reader = {"parquet": self._parquet, "csv": self._csv, "jsonl": self._jsonl}[self._config.format]
        try:
            yield from reader(file.path, skip)
        except (pa.ArrowException, OSError, UnicodeDecodeError, EOFError, csv.Error) as exc:
            raise SourceError(f"cannot read {file.path}: {type(exc).__name__}: {exc}") from exc

    def _parquet(self, path: str, skip: int) -> Iterator[list[Record | Malformed]]:
        with self._filesystem.open(path, "rb") as raw, pq.ParquetFile(raw) as file:
            groups = list(range(file.num_row_groups))
            while groups and skip >= file.metadata.row_group(groups[0]).num_rows:
                skip -= file.metadata.row_group(groups.pop(0)).num_rows
            names = [name for name in self._fields if name in file.schema_arrow.names]
            for chunk in file.iter_batches(self._config.batch_size, row_groups=groups, columns=names):
                part = chunk.slice(skip) if skip else chunk
                skip = max(0, skip - chunk.num_rows)
                if part.num_rows:
                    yield _microseconds(part).to_pylist()

    def _text(self, path: str, newline: str | None) -> Any:
        return self._filesystem.open(path, "rt", encoding="utf-8-sig", newline=newline, compression="infer")

    def _csv(self, path: str, skip: int) -> Iterator[list[Record | Malformed]]:
        with self._text(path, newline="") as file:
            reader = csv.reader(file, strict=True)
            header = next(reader, None)
            if header is None:
                return
            if len(set(header)) != len(header):
                raise SourceError(f"{path} has two columns with the same name")
            rows = (row for row in reader if row)
            for chunk in batched(islice(rows, skip, None), self._config.batch_size):
                yield [_csv_record(header, row) for row in chunk]

    def _jsonl(self, path: str, skip: int) -> Iterator[list[Record | Malformed]]:
        with self._text(path, newline="\n") as file:
            lines = (line for line in file if line.strip())
            for chunk in batched(islice(lines, skip, None), self._config.batch_size):
                yield [_json_record(line) for line in chunk]


def _position(file: _File, rows: int) -> Position:
    return {"modified": encode(file.modified), "path": file.path, "rows": rows}


def _modified(info: dict[str, Any]) -> datetime:
    for name in _MODIFIED:
        value = info.get(name)
        if isinstance(value, datetime):
            return value.astimezone(UTC) if value.tzinfo else value.replace(tzinfo=UTC)
        if isinstance(value, int | float):
            return datetime.fromtimestamp(value, UTC)
    raise SourceError(f"this storage does not report when {info.get('name')} was modified")


def _microseconds(chunk: pa.RecordBatch) -> pa.RecordBatch:
    """Python has no nanoseconds. Cut them off instead of failing on every file written by pandas."""
    fields = [
        pa.field(field.name, pa.timestamp("us", field.type.tz))
        if pa.types.is_timestamp(field.type) and field.type.unit == "ns"
        else field
        for field in chunk.schema
    ]
    return chunk.cast(pa.schema(fields), safe=False)


def _csv_record(header: list[str], row: list[str]) -> Record | Malformed:
    if len(row) != len(header):
        return Malformed(",".join(row)[:_RAW_LIMIT], f"has {len(row)} fields, the header has {len(header)}")
    return {name: value if value != "" else None for name, value in zip(header, row, strict=True)}


def _json_record(line: str) -> Record | Malformed:
    try:
        record = json.loads(line, parse_float=Decimal)
    except (ValueError, RecursionError):
        return Malformed(line.rstrip("\n")[:_RAW_LIMIT], "is not valid JSON")
    if not isinstance(record, dict):
        return Malformed(line.rstrip("\n")[:_RAW_LIMIT], "is not a JSON object")
    return record
