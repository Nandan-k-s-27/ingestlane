"""Three ways an API says where the next page is.

Page numbers and offsets are missing on purpose: a new record shifts every later page, so records are skipped or
repeated without any error.
"""

from typing import Any, Literal

import httpx2

from ingestlane.errors import SourceError
from ingestlane.validation import is_missing, lookup

Style = Literal["cursor", "next_url", "link_header", "none"]


def next_page(style: Style, path: str, response: httpx2.Response, body: Any) -> tuple[str | None, bool]:
    """Return the next page and whether the response said anything about it at all."""
    if style == "none":
        return None, True
    if style == "link_header":
        url = response.links.get("next", {}).get("url")
        return (str(response.url.join(url)) if url else None), True
    value = lookup(body, path.split("."))
    if is_missing(value):
        return None, False
    # The number 0 means "no more pages" in some APIs. The text "0" may be a real cursor.
    if value is None or value is False or value == "" or (isinstance(value, int) and value == 0):
        return None, True
    if isinstance(value, bool) or not isinstance(value, str | int):
        raise SourceError(f"next_cursor_path {path!r} points at {type(value).__name__}, expected text")
    return (str(response.url.join(str(value))) if style == "next_url" else str(value)), True
