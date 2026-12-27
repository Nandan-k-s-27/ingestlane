"""Parquet files on a local disk or any object store fsspec supports.

<url>/ingest_window=<window>/part-00000000.parquet     valid records
<url>/_rejects/ingest_window=<window>/part-….jsonl     rejected records with reasons
<url>/_manifests/<window>.json                         written last, when the window is complete
"""

import json
import math
import re
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from datetime import date, datetime
from decimal import Decimal
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from ingestlane.config import RESERVED_PREFIX, WINDOW_FOLDER, ColumnSpec
from ingestlane.errors import DestinationError
from ingestlane.model import Malformed, OutputBatch, Reject, Window, WindowState
from ingestlane.storage import TEMP_PREFIX, is_storage_error, list_names, open_filesystem, write_atomic

_PART = re.compile(r"part-(\d+)\.(?:parquet|jsonl)")
_SIMPLE_TYPES = {
    "string": pa.string(),
    "integer": pa.int64(),
    "boolean": pa.bool_(),
    "timestamp": pa.timestamp("us", tz="UTC"),
}


def arrow_schema(columns: Mapping[str, ColumnSpec]) -> pa.Schema:
    fields = [
        pa.field(name, pa.decimal128(*size) if (size := spec.decimal_size) else _SIMPLE_TYPES[spec.type])
        for name, spec in columns.items()
    ]
    return pa.schema(
        [
            *fields,
            pa.field(f"{RESERVED_PREFIX}batch_id", pa.string(), nullable=False),
            pa.field(f"{RESERVED_PREFIX}loaded_at", pa.timestamp("us", tz="UTC"), nullable=False),
        ]
    )


class ObjectStorageDestination:
    def __init__(self, url: str, columns: Mapping[str, ColumnSpec]) -> None:
        self._filesystem, self._root = open_filesystem(url)
        self._schema = arrow_schema(columns)

    def _data(self, window: Window) -> str:
        return f"{self._root}/{WINDOW_FOLDER}={window.id}"

    def _rejects(self, window: Window) -> str:
        return f"{self._root}/_rejects/{WINDOW_FOLDER}={window.id}"

    def rollback(self, window: Window, sequence: int) -> None:
        with _reported("look for unfinished files in the destination"):
            if sequence == 0:  # the window starts again, so a list of its files would be wrong
                self._put(f"{self._root}/_manifests/{window.id}.json", None)
            for folder in (self._data(window), self._rejects(window)):
                for name in list_names(self._filesystem, folder):
                    part = _PART.fullmatch(name)
                    if name.startswith(TEMP_PREFIX) or (part and int(part[1]) >= sequence):
                        self._filesystem.rm_file(f"{folder}/{name}")

    def write(self, batch: OutputBatch) -> None:
        name = f"part-{batch.sequence:08d}"
        with _reported(f"write batch {batch.batch_id}"):
            self._put(f"{self._rejects(batch.window)}/{name}.jsonl", _jsonl(batch) if batch.rejects else None)
            self._put(f"{self._data(batch.window)}/{name}.parquet", self._parquet(batch) if batch.rows else None)

    def _put(self, path: str, data: bytes | None) -> None:
        """Replace a file. No data means the file must not exist, even if an earlier attempt wrote one."""
        if data is not None:
            write_atomic(self._filesystem, path, data)
        elif self._filesystem.exists(path):
            self._filesystem.rm_file(path)

    def _parquet(self, batch: OutputBatch) -> bytes:
        count = len(batch.rows)
        values = [
            *(list(column) for column in zip(*batch.rows, strict=True)),
            pa.repeat(batch.batch_id, count),
            pa.repeat(pa.scalar(batch.window.opened_at, pa.timestamp("us", tz="UTC")), count),
        ]
        arrays = [
            item if isinstance(item, pa.Array) else pa.array(item, type=field.type)
            for item, field in zip(values, self._schema, strict=True)
        ]
        sink = pa.BufferOutputStream()
        pq.write_table(pa.Table.from_arrays(arrays, schema=self._schema), sink, compression="zstd")
        return bytes(sink.getvalue())

    def commit(self, state: WindowState) -> None:
        """List the files of a finished window. A reader that must not see unfinished work starts here."""
        window = state.window
        with _reported("write the manifest"):
            files = [
                f"{WINDOW_FOLDER}={window.id}/{name}"
                for name in list_names(self._filesystem, self._data(window))
                if _PART.fullmatch(name)
            ]
            if not files and not state.rejected:
                return
            manifest = {
                "window": window.id,
                "opened_at": window.opened_at,
                "lower": window.bounds.lower,
                "lower_inclusive": window.bounds.lower_inclusive,
                "upper": window.bounds.upper,
                "rows": state.rows,
                "rejected": state.rejected,
                "files": files,
            }
            body = json.dumps(plain(manifest), indent=2).encode()
            write_atomic(self._filesystem, f"{self._root}/_manifests/{window.id}.json", body)


def _jsonl(batch: OutputBatch) -> bytes:
    return b"".join(_reject_line(batch.batch_id, reject) for reject in batch.rejects)


def _reject_line(batch_id: str, reject: Reject) -> bytes:
    record = reject.record
    line = {
        "batch_id": batch_id,
        "index": reject.index,
        "problems": [{"column": p.column, "rule": p.rule, "message": p.message} for p in reject.problems],
        "record": record.raw if isinstance(record, Malformed) else plain(record),
    }
    return json.dumps(line).encode("ascii") + b"\n"


def plain(value: Any) -> Any:
    """Anything a source can return, as valid JSON. A rejected record must never crash the rejects file."""
    match value:
        case None | bool() | int() | str():
            return value
        case float():
            return value if math.isfinite(value) else str(value)
        case Decimal():
            return str(value)
        case datetime() | date():
            return value.isoformat()
        case bytes():
            return value.hex()
        case Mapping():
            return {str(key): plain(item) for key, item in value.items()}
        case list() | tuple():
            return [plain(item) for item in value]
        case _:
            return str(value)


@contextmanager
def _reported(action: str) -> Iterator[None]:
    """Storage failures become a DestinationError. Programming errors pass through untouched."""
    try:
        yield
    except Exception as exc:
        if is_storage_error(exc):
            raise DestinationError(f"could not {action}: {exc}") from exc
        raise
