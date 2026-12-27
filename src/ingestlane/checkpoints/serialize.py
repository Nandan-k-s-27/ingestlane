"""PipelineState to JSON and back."""

import json
from typing import Any

from ingestlane.codec import decode, encode
from ingestlane.errors import CheckpointError
from ingestlane.model import Bounds, CursorValue, PipelineState, Window, WindowState


def _encode(value: CursorValue | None) -> list[str] | None:
    return None if value is None else encode(value)


def _decode(value: object) -> Any:
    return None if value is None else decode(value)


def dumps(state: PipelineState) -> str:
    body: dict[str, Any] = {
        "fingerprint": state.fingerprint,
        "watermark": _encode(state.watermark),
        "window": None,
    }
    if (progress := state.window) is not None:
        bounds = progress.window.bounds
        body["window"] = {
            "id": progress.window.id,
            "opened_at": encode(progress.window.opened_at),
            "lower": encode(bounds.lower),
            "lower_inclusive": bounds.lower_inclusive,
            "upper": _encode(bounds.upper),
            "sequence": progress.sequence,
            "position": None if progress.position is None else dict(progress.position),
            "high": _encode(progress.high),
            "rows": progress.rows,
            "rejected": progress.rejected,
            "shape": progress.shape,
        }
    return json.dumps(body, sort_keys=True)


def loads(text: str) -> PipelineState:
    try:
        body = json.loads(text)
        window = None
        if (raw := body["window"]) is not None:
            bounds = Bounds(decode(raw["lower"]), raw["lower_inclusive"], _decode(raw["upper"]))
            window = WindowState(
                window=Window(raw["id"], bounds, decode(raw["opened_at"])),
                sequence=raw["sequence"],
                position=raw["position"],
                high=_decode(raw["high"]),
                rows=raw["rows"],
                rejected=raw["rejected"],
                shape=raw.get("shape", ""),
            )
        return PipelineState(body["fingerprint"], _decode(body["watermark"]), window)
    except (ValueError, KeyError, TypeError) as exc:
        raise CheckpointError("the saved checkpoint is damaged") from exc
