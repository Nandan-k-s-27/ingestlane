"""REST APIs with cursor, next-URL or Link-header pagination."""

import re
import time
from collections.abc import Callable, Iterator
from datetime import UTC, datetime
from typing import Annotated, Any, ClassVar, Literal, Self
from urllib.parse import quote, unquote, unquote_plus

import httpx2
import structlog
from pydantic import Field, HttpUrl, field_validator, model_validator

from ingestlane.config import Pipeline, SecretRef, SourceConfig, Strict, reject_credentials
from ingestlane.errors import PositionExpired, SourceError
from ingestlane.http.client import ApiClient, ApiStatusError, RetryPolicy, origin, parse_json
from ingestlane.http.limiter import TokenBucket
from ingestlane.http.pagination import Style, next_page
from ingestlane.model import Batch, Bounds, CursorValue, Malformed, Position, Record
from ingestlane.validation import is_missing, lookup

_SECRET_NAME = re.compile(
    r"token(?!s(?:_|$))|secret|passw|pwd|api[-_]?key|access[-_]?key|auth(?!or(?!iz))|signature|credential"
    r"|session[-_]?id|^(?:key|sig|appid)$",
    re.IGNORECASE,
)
"""`max_tokens` and `author` are harmless; `key` and `sig` are only secrets as the whole name."""
_EXPIRED = frozenset({400, 404, 410, 422})
"""What APIs answer when a saved page cursor is too old."""

log = structlog.get_logger("ingestlane")


class RateLimit(Strict):
    requests: Annotated[int, Field(gt=0)]
    per_seconds: Annotated[float, Field(gt=0, allow_inf_nan=False)] = 1
    burst: Annotated[int, Field(ge=1)] = 1


class Retry(Strict):
    attempts: Annotated[int, Field(ge=1, le=20)] = 5
    base_seconds: Annotated[float, Field(ge=0, le=60)] = 0.5
    cap_seconds: Annotated[float, Field(ge=0, le=3600)] = 30
    max_retry_after_seconds: Annotated[float, Field(ge=0, le=86400)] = 300


class RestConfig(SourceConfig):
    identity: ClassVar[tuple[str, ...]] = ("base_url", "path", "params", "records_path")

    type: Literal["rest"]
    base_url: HttpUrl
    path: str = ""
    params: dict[str, str | int | bool | SecretRef] = Field(default_factory=dict)
    """Sent with every request. A secret belongs in an environment variable: {env: NAME}."""
    token: SecretRef | None = None
    token_header: Annotated[str, Field(pattern=r"^[A-Za-z0-9-]+$")] = "Authorization"  # noqa: S105 - a header name
    token_scheme: Annotated[str, Field(pattern=r"^[A-Za-z0-9-]+$")] | None = "Bearer"  # noqa: S105

    records_path: str = "data"
    """Dotted path to the list of records. Empty if the response itself is the list."""
    pagination: Style = "cursor"
    next_cursor_path: str = "next_cursor"
    next_cursor_optional: bool = False
    """True if the API leaves the field out on its last page. Otherwise that is taken for a wrong path."""
    page_param: str = "cursor"
    pages_per_batch: Annotated[int, Field(ge=1, le=1000)] = 1
    """Join small pages into one output file."""

    since_param: str | None = "updated_since"
    """Query parameter for the lower bound. null if the API cannot filter; the library then filters itself."""
    until_param: str | None = None

    rate_limit: RateLimit = RateLimit(requests=5)
    retry: Retry = Retry()
    timeout_seconds: Annotated[float, Field(gt=0, le=3600)] = 30

    @field_validator("base_url")
    @classmethod
    def _plain_base(cls, value: HttpUrl) -> HttpUrl:
        reject_credentials(str(value))
        if value.query or value.fragment:
            raise ValueError("must not contain a query; use params")
        return value

    @field_validator("path")
    @classmethod
    def _plain_path(cls, value: str) -> str:
        if "?" in value or "#" in value or "://" in value:
            raise ValueError("must be a path only; use base_url and params for the rest")
        return value

    @model_validator(mode="after")
    def _parameters(self) -> Self:
        for name, value in self.params.items():
            if _SECRET_NAME.search(name) and not isinstance(value, SecretRef):
                raise ValueError(f"params.{name} looks like a secret; write {{env: VARIABLE_NAME}} instead")
        generated = [n for n in (self.since_param, self.until_param) if n]
        if self.pagination == "cursor":
            generated.append(self.page_param)
        clashes = {name for name in generated if name in self.params or generated.count(name) > 1}
        if clashes:
            raise ValueError(f"query parameter {', '.join(sorted(clashes))} is set twice")
        return self

    def warnings(self) -> list[str]:
        found = []
        if self.base_url.scheme == "http" and self.token is not None:
            found.append("source.base_url uses http, so the token travels unencrypted")
        secret = [name for name, value in self.params.items() if isinstance(value, SecretRef)]
        if self.base_url.scheme == "http" and secret:
            found.append(f"source.base_url uses http, so params.{', params.'.join(secret)} travels unencrypted")
        if self.since_param is None:
            found.append("source.since_param is null: every run downloads everything and keeps only what is new")
        refs = [self.token, *(value for value in self.params.values() if isinstance(value, SecretRef))]
        found += [
            f"environment variable {ref.env} is not set" for ref in refs if ref is not None and not ref.is_set
        ]
        return found


class RestSource:
    config_model: ClassVar[type[SourceConfig]] = RestConfig

    def __init__(
        self,
        config: RestConfig,
        *,
        transport: httpx2.BaseTransport | None = None,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        limit, retry = config.rate_limit, config.retry
        self._config = config
        base, path = str(config.base_url), config.path
        # A slash at the end is kept: for some APIs /orders and /orders/ are two addresses.
        self._url = httpx2.URL(f"{base.rstrip('/')}/{path.lstrip('/')}" if path else base)
        self._secret = [name for name, value in config.params.items() if isinstance(value, SecretRef)]
        self._params = {
            name: value.resolve().get_secret_value() if isinstance(value, SecretRef) else _text(value)
            for name, value in config.params.items()
        }
        self._client = ApiClient(
            str(config.base_url),
            token=config.token.resolve() if config.token else None,
            token_header=config.token_header,
            token_scheme=config.token_scheme,
            retry=RetryPolicy(
                retry.attempts, retry.base_seconds, retry.cap_seconds, retry.max_retry_after_seconds
            ),
            limiter=TokenBucket(limit.requests / limit.per_seconds, limit.burst, sleep=sleep),
            timeout=config.timeout_seconds,
            transport=transport,
            sleep=sleep,
        )

    @classmethod
    def create(cls, pipeline: Pipeline[Any]) -> "RestSource":
        return cls(pipeline.source)

    def close(self) -> None:
        self._client.close()

    def plan(self, bounds: Bounds, now: datetime) -> Bounds | None:
        """An API cannot say what its newest record is, so the run ends at the moment it started."""
        if not isinstance(bounds.lower, datetime):
            return bounds  # a number has no "now"; the window ends where the pages end
        if bounds.lower > now:
            return None
        return Bounds(bounds.lower, bounds.lower_inclusive, now)

    def read(self, bounds: Bounds, position: Position | None) -> Iterator[Batch]:
        page: str | None = None if position is None else position["page"]
        if position is not None and page is None:
            return  # the last page was already delivered
        if position is not None and position.get("style", self._config.pagination) != self._config.pagination:
            raise PositionExpired("source.pagination has changed, so the saved page means something else")
        seen = {page}
        first_request, resumed = True, page is not None
        records: list[Record | Malformed] = []
        pages = 0
        while True:
            try:
                response = self._fetch(bounds, page)
            except ApiStatusError as exc:
                if first_request and resumed and exc.status in _EXPIRED:
                    raise PositionExpired(f"the saved page is no longer accepted: {exc}") from exc
                raise
            first_request = False
            body = None if response.status_code == 204 else parse_json(response)
            found = [] if response.status_code == 204 else self._records(body)
            page, stated = next_page(self._config.pagination, self._config.next_cursor_path, response, body)
            if not stated and found and not self._config.next_cursor_optional:
                raise SourceError(
                    f"next_cursor_path {self._config.next_cursor_path!r} is not in the response, so further pages "
                    "would be missed. Correct it, or set next_cursor_optional: true if the API leaves it out on "
                    "its last page. For an API without pages use pagination: none"
                )
            page = self._without_secrets(page)
            if page is not None and page in seen:
                raise SourceError(
                    "the API returned a page that was already read; stopping instead of looping forever"
                )
            seen.add(page)
            records.extend(found)
            pages += 1
            if page is None or pages == self._config.pages_per_batch:
                yield Batch(records, {"page": page, "style": self._config.pagination})
                records, pages = [], 0
            if page is None:
                return

    @property
    def _pages_are_links(self) -> bool:
        return self._config.pagination in ("next_url", "link_header")

    def _is_own(self, page: str) -> bool:
        return origin(httpx2.URL(page)) == origin(self._url)

    def _without_secrets(self, page: str | None) -> str | None:
        """Many APIs repeat the query in the link to the next page, and that link is saved in the checkpoint.

        The text is only cut. Reading and writing the query again would change other parameters, and with them a
        page cursor or a signature. On another host a parameter of the same name may be its own, so there only
        our value counts. An API may also repeat our key under another name, such as `token`. Both names must then
        look like a secret, because {env: ...} may also hold a tenant or a date that the next page needs.
        """
        if page is None or not self._secret or not self._pages_are_links:
            return page
        secrets, own = {name.casefold(): self._params[name] for name in self._secret}, self._is_own(page)

        keys = [value for name, value in secrets.items() if _SECRET_NAME.search(name) and len(value) >= 8]

        def is_secret(part: str) -> bool:
            name, _, value = part.partition("=")
            found = {unquote(value), unquote_plus(value)}  # some APIs leave a + as it is
            name = unquote_plus(name).casefold()
            if name in secrets and (own or secrets[name] in found):
                return True
            return _SECRET_NAME.search(name) is not None and any(key in found for key in keys)

        address, _, query = page.partition("#")[0].partition("?")
        kept = "&".join(part for part in query.split("&") if not is_secret(part))
        return f"{address}?{kept}" if kept else address

    def _with_secrets(self, page: str) -> str:
        """Another host must not get them."""
        if not self._secret or not self._is_own(page):
            return page
        added = "&".join(f"{quote(name, safe='')}={quote(self._params[name], safe='')}" for name in self._secret)
        return f"{page}{'&' if '?' in page else '?'}{added}"

    def _fetch(self, bounds: Bounds, page: str | None) -> httpx2.Response:
        config = self._config
        if page is not None and self._pages_are_links:
            clean = self._without_secrets(page) or page  # an older version may have saved it with the secret
            return self._client.get(httpx2.URL(self._with_secrets(clean)))
        params = dict(self._params)
        if config.since_param:
            params[config.since_param] = _bound(bounds.lower)
        if config.until_param and bounds.upper is not None:
            params[config.until_param] = _bound(bounds.upper)
        if page is not None:
            params[config.page_param] = page
        return self._client.get(self._url, params or None)

    def _records(self, body: Any) -> list[Record | Malformed]:
        path = self._config.records_path
        found = lookup(body, path.split(".")) if path else body
        if found is None:
            return []  # some APIs send null instead of an empty list
        if is_missing(found):
            raise SourceError(f"records_path {path!r} is not in the response")
        if not isinstance(found, list):
            raise SourceError(f"records_path {path!r} points at {type(found).__name__}, expected a list")
        return [
            item if isinstance(item, dict) else Malformed(str(item)[:1000], "is not a JSON object")
            for item in found
        ]


def _text(value: str | int | bool) -> str:
    return str(value).lower() if isinstance(value, bool) else str(value)


def _bound(value: CursorValue) -> str:
    if isinstance(value, datetime):
        return value.astimezone(UTC).isoformat().replace("+00:00", "Z")
    return str(value)
