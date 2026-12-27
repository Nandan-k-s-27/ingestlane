"""Command line: validate, run, state, connectors."""

import argparse
import json
import re
import signal
import sys
from collections.abc import Callable, Sequence
from datetime import datetime
from pathlib import Path
from types import FrameType
from typing import Any

import structlog

from ingestlane import __version__
from ingestlane.api import default_state_dir, run_pipeline
from ingestlane.checkpoints import SqliteCheckpoints
from ingestlane.config import PIPELINE_NAME, load_pipeline
from ingestlane.errors import ConfigError, IngestlaneError, PipelineLocked
from ingestlane.logging import configure
from ingestlane.registry import available

OK, FAILED, BAD_CONFIG, LOCKED, INTERRUPTED, TERMINATED = 0, 1, 2, 3, 130, 143


def _out(text: str) -> None:
    sys.stdout.write(text + "\n")


def _err(text: str) -> None:
    sys.stderr.write(text + "\n")


def _validate(args: argparse.Namespace) -> int:
    pipeline = load_pipeline(args.file)
    for warning in pipeline.warnings():
        _err(f"warning: {warning}")
    _out(f"{args.file} is valid: {pipeline.name}, {pipeline.source.type} source, {len(pipeline.columns)} columns")
    return OK


def _run(args: argparse.Namespace) -> int:
    configure(args.log_level, True if args.log_json else None)
    pipeline = load_pipeline(args.file)
    # A different working directory means different checkpoints, so always say which ones are used.
    structlog.get_logger("ingestlane").info("checkpoints", folder=str(args.state_dir.resolve()))
    for warning in pipeline.warnings():
        structlog.get_logger("ingestlane").warning("check_the_definition", message=warning)
    log = structlog.get_logger("ingestlane")
    try:
        summary = run_pipeline(pipeline, checkpoints=SqliteCheckpoints(args.state_dir))
    except Exception as exc:
        # One event for alerts to match on.
        # An unexpected error may hold data in its text, so only its type is logged.
        detail = {"message": str(exc)} if isinstance(exc, IngestlaneError) else {}
        log.error("run_failed", pipeline=pipeline.name, error=type(exc).__name__, **detail)
        raise
    log.info("run_complete", **summary.as_dict())
    _out(json.dumps(summary.as_dict()))
    return OK


def _state(args: argparse.Namespace) -> int:
    store = SqliteCheckpoints(args.state_dir)
    if args.reset:
        if not args.yes:
            _err(
                f"This forgets how far {args.pipeline} has read. The next run starts at cursor.initial and writes "
                "everything a second time; files already written stay. Add --yes to confirm."
            )
            return BAD_CONFIG
        with store.lock(args.pipeline):
            existed = store.delete(args.pipeline)
        _out(f"{args.pipeline}: checkpoint removed" if existed else f"{args.pipeline}: no checkpoint")
        return OK
    state = store.load(args.pipeline)
    if state is None:
        _err(f"{args.pipeline}: no checkpoint in {store.path}")
        return FAILED
    window = state.window
    body: dict[str, Any] = {
        "pipeline": args.pipeline,
        "watermark": _show(state.watermark),
        "unfinished_window": None,
    }
    if window is not None:
        body["unfinished_window"] = {
            "id": window.window.id,
            "lower": _show(window.window.bounds.lower),
            "upper": _show(window.window.bounds.upper),
            "batches_done": window.sequence,
            "rows": window.rows,
            "rejected": window.rejected,
        }
    _out(json.dumps(body, indent=2))
    return OK


def _show(value: datetime | int | None) -> str | int | None:
    return value.isoformat() if isinstance(value, datetime) else value


def _connectors(_: argparse.Namespace) -> int:
    for name, points in available().items():
        for point in points:
            _out(f"{name:<20} {point.value}  ({point.dist.name if point.dist else 'unknown package'})")
    return OK


def _pipeline_name(value: str) -> str:
    """The name becomes part of a file name, so it must not contain a path."""
    if not re.fullmatch(PIPELINE_NAME, value):
        raise argparse.ArgumentTypeError(f"{value!r} is not a pipeline name")
    return value


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="ingestlane", description="Config-driven data ingestion.")
    parser.add_argument("--version", action="version", version=f"ingestlane {__version__}")
    commands = parser.add_subparsers(required=True, metavar="command")

    def command(name: str, handler: Callable[[argparse.Namespace], int], text: str) -> argparse.ArgumentParser:
        sub = commands.add_parser(name, help=text, description=text)
        sub.set_defaults(handler=handler)
        return sub

    def state_dir(sub: argparse.ArgumentParser) -> None:
        sub.add_argument(
            "--state-dir", type=Path, default=default_state_dir(),
            help="folder for checkpoints (default: INGESTLANE_STATE_DIR or .ingestlane)",
        )  # fmt: skip

    validate = command("validate", _validate, "Check a definition without calling anything.")
    validate.add_argument("file", type=Path)

    run = command("run", _run, "Run a pipeline once, continuing after a crash.")
    run.add_argument("file", type=Path)
    run.add_argument("--log-level", choices=["debug", "info", "warning", "error"], default="info")
    run.add_argument("--log-json", action="store_true", help="JSON logs even in a terminal")
    state_dir(run)

    state = command("state", _state, "Show or reset a checkpoint.")
    state.add_argument("pipeline", type=_pipeline_name, help="the name inside the definition, not the file")
    state.add_argument("--reset", action="store_true", help="forget the position and start again")
    state.add_argument("--yes", action="store_true", help="confirm --reset")
    state_dir(state)

    command("connectors", _connectors, "List installed source types.")
    return parser


def _terminate(_signal: int, _frame: FrameType | None) -> None:
    raise SystemExit(TERMINATED)


def main(argv: Sequence[str] | None = None) -> int:
    """Errors a user can fix are one line. Anything else is a bug and keeps its traceback."""
    args = _parser().parse_args(argv)
    handler: Callable[[argparse.Namespace], int] = args.handler
    try:
        return handler(args)
    except ConfigError as exc:
        _err(f"error: {exc}")
        return BAD_CONFIG
    except PipelineLocked as exc:
        _err(f"error: {exc}")
        return LOCKED
    except IngestlaneError as exc:
        _err(f"error: {exc}")
        return FAILED
    except KeyboardInterrupt:
        _err("interrupted; run the same command again to continue")
        return INTERRUPTED


def entrypoint() -> None:
    signal.signal(signal.SIGTERM, _terminate)  # stop at once: a run is safe to kill at any moment
    sys.exit(main())
