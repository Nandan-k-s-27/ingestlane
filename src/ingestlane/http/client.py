"""GET with retries that respect the server, a rate limit, and a token that never leaves its own host."""

import json
import logging
import random
import re
import time
from collections.abc import Callable, Mapping
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from importlib.metadata import version
from typing import Any

import httpx2
import structlog
from pydantic import SecretStr

from ingestlane.errors import ConfigError, SourceError
from ingestlane.http.limiter import TokenBucket
from ingestlane.validation import parse_number

RETRYABLE = frozenset({408, 429, 500, 502, 503, 504})
_SECONDS = re.compile(r"\d{1,9}", re.ASCII)
_DEFAULT_PORTS = {"http": 80, "https": 443}

log = structlog.get_logger("ingestlane")

_requesting: ContextVar[bool] = ContextVar("ingestlane_requesting", default=False)


def _hide_query(record: logging.LogRecord) -> bool:
    """httpx2 logs every full URL. Cut the query of our own requests, and leave those of the host program alone."""
    if _requesting.get() and isinstance(record.args, tuple):
        record.args = tuple(
            str(arg.copy_with(query=None)) if isinstance(arg, httpx2.URL) else arg for arg in record.args
        )
    return True


@dataclass(frozen=True, slots=True)
class RetryPolicy:
    attempts: int = 5
    base: float = 0.5
    cap: float = 30.0
    max_retry_after: float = 300.0

    def delay(self, attempt: int) -> float:
        """Full jitter: a random wait stops many clients from coming back at the same instant."""
        return random.uniform(0, min(self.cap, self.base * 2 ** min(attempt, 32)))  # noqa: S311 - not a secret


def parse_retry_after(value: str | None, now: datetime) -> float | None:
    """Both forms in the standard: seconds, or an HTTP date. Anything else is ignored."""
    if value is None:
        return None
    if _SECONDS.fullmatch(value.strip()):
        return float(value)
    try:
        when = parsedate_to_datetime(value)
    except ValueError:
        return None
    if when.tzinfo is None:
        when = when.replace(tzinfo=UTC)
    return max(0.0, (when - now).total_seconds())


class ApiClient:
    def __init__(
        self,
        base_url: str,
        *,
        token: SecretStr | None = None,
        token_header: str = "Authorization",  # noqa: S107 - a header name
        token_scheme: str | None = "Bearer",  # noqa: S107
        retry: RetryPolicy | None = None,
        limiter: TokenBucket | None = None,
        timeout: float = 30.0,
        transport: httpx2.BaseTransport | None = None,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        logging.getLogger("httpx2").addFilter(_hide_query)  # adding it again changes nothing
        self._base = httpx2.URL(base_url)
        self._auth: dict[str, str] = {}
        if token is not None:
            secret = token.get_secret_value()
            if not secret.isascii() or not secret.isprintable():
                raise ConfigError("the API token contains characters that are not allowed in a header")
            self._auth[token_header] = f"{token_scheme} {secret}" if token_scheme else secret
        self._retry, self._limiter = retry or RetryPolicy(), limiter
        self._sleep, self._clock = sleep, clock
        # Redirects are not followed: each one is a chance to be sent somewhere unexpected.
        self._http = httpx2.Client(
            timeout=timeout,
            transport=transport,
            follow_redirects=False,
            headers={"User-Agent": f"ingestlane/{version('ingestlane')}", "Accept": "application/json"},
        )

    def close(self) -> None:
        self._http.close()

    def get(self, url: httpx2.URL, params: Mapping[str, str] | None = None) -> httpx2.Response:
        if url.scheme not in _DEFAULT_PORTS:
            raise SourceError(f"refusing to follow a {url.scheme or 'relative'} address")
        headers = self._auth if origin(url) == origin(self._base) else {}
        if self._auth and not headers:
            log.warning("token_withheld_from_other_host", host=url.host)
        where = f"{url.host}{url.path}"  # the query string may hold data or secrets, so it stays out of messages
        for attempt in range(self._retry.attempts):
            last_try = attempt == self._retry.attempts - 1
            if self._limiter is not None:
                self._limiter.acquire()  # retries count against the limit as well
            ours = _requesting.set(True)
            try:
                response = self._http.get(url, params=params, headers=headers)
            except (httpx2.UnsupportedProtocol, httpx2.LocalProtocolError) as exc:
                raise SourceError(f"invalid request to {where}: {type(exc).__name__}") from exc
            except (httpx2.TransportError, httpx2.DecodingError) as exc:
                if last_try:
                    raise SourceError(
                        f"{where} failed {self._retry.attempts} times, last with {type(exc).__name__}"
                    ) from exc
                self._wait(self._retry.delay(attempt), where, type(exc).__name__)
                continue
            finally:
                _requesting.reset(ours)
            if response.is_success:
                return response
            status = response.status_code
            if status not in RETRYABLE:
                raise ApiStatusError(status, where)
            if last_try:
                raise ApiStatusError(status, where, f" after {self._retry.attempts} attempts")
            asked = parse_retry_after(response.headers.get("Retry-After"), self._clock())
            if asked is not None and asked > self._retry.max_retry_after:
                # Coming back early would only make it worse. The checkpoint is safe, so stop.
                raise ApiStatusError(status, where, f"; the server asks to wait {asked:.0f} seconds")
            self._wait(self._retry.delay(attempt) if asked is None else asked, where, status)
        raise AssertionError("unreachable: attempts is at least 1")

    def _wait(self, seconds: float, where: str, reason: object) -> None:
        log.warning("retrying", url=where, reason=reason, wait_seconds=round(seconds, 2))
        self._sleep(seconds)


class ApiStatusError(SourceError):
    def __init__(self, status: int, where: str, detail: str = "") -> None:
        hint = {401: " (is the token right?)", 403: " (may the token read this?)"}.get(status, "")
        if 300 <= status < 400:
            hint = " (redirects are not followed; put the final address in base_url)"
        super().__init__(f"{where} answered {status}{hint}{detail}")
        self.status = status


def origin(url: httpx2.URL) -> tuple[str, str, int | None]:
    return url.scheme, url.host.lower(), url.port or _DEFAULT_PORTS.get(url.scheme)


def parse_json(response: httpx2.Response) -> Any:
    """Numbers with a decimal point become Decimal. A float would change 0.1 before validation even starts."""
    try:
        return json.loads(response.content, parse_float=parse_number)
    except (ValueError, RecursionError) as exc:
        kind = response.headers.get("Content-Type", "no content type")
        raise SourceError(f"{response.url.host}{response.url.path} did not return valid JSON ({kind})") from exc
