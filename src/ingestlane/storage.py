"""The few file operations that differ between a local disk and an object store."""

import os
from pathlib import Path
from typing import Any
from uuid import uuid4

import fsspec
import pyarrow as pa
from fsspec.implementations.local import LocalFileSystem

from ingestlane.errors import ConfigError

TEMP_PREFIX = ".tmp-"


def open_filesystem(url: str) -> tuple[Any, str]:
    """Return the filesystem and the path inside it. Credentials come from the environment, never from the URL."""
    try:
        filesystem, path = fsspec.core.url_to_fs(url)
    except ImportError as exc:
        raise ConfigError(f"{url.split('://', maxsplit=1)[0]} storage needs an extra package: {exc}") from exc
    except ValueError as exc:
        raise ConfigError(f"unsupported storage URL: {exc}") from exc
    return filesystem, path.rstrip("/")


def is_storage_error(exc: Exception) -> bool:
    """True if the storage failed, False for a bug. Some botocore errors, such as missing keys, are no OSError."""
    return isinstance(exc, OSError | pa.ArrowIOError) or type(exc).__module__.startswith(
        ("botocore", "aiobotocore")
    )


def write_atomic(filesystem: Any, path: str, data: bytes) -> None:
    """Readers see the old file or the new one, never half of it."""
    if not isinstance(filesystem, LocalFileSystem):
        filesystem.pipe_file(path, data)  # object stores publish an upload only when it is complete
        return
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    temporary = target.with_name(f"{TEMP_PREFIX}{uuid4().hex}")
    try:
        with temporary.open("wb") as file:
            file.write(data)
            file.flush()
            os.fsync(file.fileno())
        temporary.replace(target)
    except BaseException:
        temporary.unlink(missing_ok=True)
        raise
    if os.name == "posix":  # make the rename itself survive a power failure
        descriptor = os.open(target.parent, os.O_RDONLY)
        try:
            os.fsync(descriptor)
        finally:
            os.close(descriptor)


def list_names(filesystem: Any, folder: str) -> list[str]:
    """File names directly inside a folder. A folder that does not exist is empty."""
    filesystem.invalidate_cache(folder)
    try:
        return sorted(path.rstrip("/").rsplit("/", 1)[-1] for path in filesystem.ls(folder, detail=False))
    except FileNotFoundError:
        return []
