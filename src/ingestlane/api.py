"""The Python entry point. The command line is a thin layer over this."""

import os
from datetime import datetime
from pathlib import Path
from typing import Any

from ingestlane.checkpoints import SqliteCheckpoints
from ingestlane.config import Pipeline
from ingestlane.destinations import ObjectStorageDestination
from ingestlane.model import CheckpointStore, Destination, Source
from ingestlane.registry import load_connector
from ingestlane.runner import Runner, RunSummary, utc_now


def default_state_dir() -> Path:
    return Path(os.environ.get("INGESTLANE_STATE_DIR") or ".ingestlane")


def run_pipeline(
    pipeline: Pipeline[Any],
    *,
    checkpoints: CheckpointStore | None = None,
    source: Source | None = None,
    destination: Destination | None = None,
    now: datetime | None = None,
) -> RunSummary:
    """Run a pipeline once. Finishes an interrupted window first, then reads what is new.

    `source`, `destination`, `checkpoints` and `now` replace the configured parts, mainly for tests.
    """
    own_source = source is None
    if source is None:
        source = load_connector(pipeline.source.type).create(pipeline)
    try:
        # `is None`, not `or`: a store that counts its entries is false while it is empty.
        if destination is None:
            destination = ObjectStorageDestination(pipeline.destination.url, pipeline.columns)
        if checkpoints is None:
            checkpoints = SqliteCheckpoints(default_state_dir())
        runner = Runner(
            pipeline,
            source,
            destination,
            checkpoints,
            clock=utc_now if now is None else lambda: now,
        )
        return runner.run()
    finally:
        if own_source:
            source.close()
