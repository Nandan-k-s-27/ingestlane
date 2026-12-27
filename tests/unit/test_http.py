from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

import httpx2
import pytest
from hypothesis import given
from hypothesis import strategies as st
from pydantic import SecretStr

from ingestlane.errors import ConfigError, SourceError
from ingestlane.http.client import ApiClient, ApiStatusError, RetryPolicy, parse_json, parse_retry_after
from ingestlane.http.limiter import TokenBucket
from ingestlane.http.pagination import next_page

BASE = "https://api.example.com"
NOW = datetime(2026, 1, 1, tzinfo=UTC)
Reply = httpx2.Response | Exception


class Script:
    """Answers with a fixed list of replies and remembers every request and wait."""

    def __init__(self, *replies: Reply, **options: Any) -> None:
        self.replies, self.requests, self.waits = list(replies), list[httpx2.Request](), list[float]()
        self.client = ApiClient(
            BASE,
            token=SecretStr("s3cret"),
            transport=httpx2.MockTransport(self._answer),
            sleep=self.waits.append,
            clock=lambda: NOW,
            **options,
        )

    def _answer(self, request: httpx2.Request) -> httpx2.Response:
        self.requests.append(request)
        reply = self.replies.pop(0)
        if isinstance(reply, Exception):
            raise reply
        return reply

    def get(self, url: str = f"{BASE}/orders") -> httpx2.Response:
        try:
            return self.client.get(httpx2.URL(url))
        finally:
            self.client.close()


def status(code: int, **headers: str) -> httpx2.Response:
    return httpx2.Response(code, headers={k.replace("_", "-"): v for k, v in headers.items()})


@pytest.mark.parametrize("code", [408, 429, 500, 502, 503, 504])
def test_temporary_failures_are_retried(code: int) -> None:
    script = Script(status(code), httpx2.ConnectError("down"), httpx2.ReadTimeout("slow"), status(200))
    assert script.get().status_code == 200
    assert len(script.waits) == 3


@pytest.mark.parametrize("code", [301, 400, 401, 403, 404, 501])
def test_permanent_failures_are_not(code: int) -> None:
    script = Script(status(code))
    with pytest.raises(ApiStatusError) as error:
        script.get()
    assert (error.value.status, script.waits) == (code, [])


@pytest.mark.parametrize("reply", [status(503), httpx2.ConnectError("down")])
def test_gives_up_after_the_last_attempt(reply: Reply) -> None:
    script = Script(reply, reply, retry=RetryPolicy(attempts=2))
    with pytest.raises(SourceError, match=r"2 (times|attempts)"):
        script.get()
    assert len(script.waits) == 1


def test_a_wrong_scheme_is_not_retried() -> None:
    script = Script(httpx2.LocalProtocolError("bad header"))
    with pytest.raises(SourceError, match="invalid request"):
        script.get()
    with pytest.raises(SourceError, match="refusing to follow a file"):
        script.get("file:///etc/passwd")


def test_the_server_decides_how_long_to_wait() -> None:
    script = Script(
        status(429, Retry_After="7"), status(503, Retry_After="Thu, 01 Jan 2026 00:01:00 GMT"), status(200)
    )
    script.get()
    assert script.waits == [7, 60]


def test_a_very_long_wait_ends_the_run_instead() -> None:
    script = Script(status(429, Retry_After="86400"))
    with pytest.raises(SourceError, match="wait 86400 seconds"):
        script.get()
    assert script.waits == []


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (None, None),
        ("0", 0),
        (" 5 ", 5),
        ("-5", None),
        ("²", None),
        ("soon", None),
        ("", None),
        ("Wed, 31 Dec 2025 23:59:00 GMT", 0),
        ("Thu, 01 Jan 2026 00:00:30", 30),
    ],
)
def test_retry_after_forms(value: str | None, expected: float | None) -> None:
    assert parse_retry_after(value, NOW) == expected


@given(attempt=st.integers(0, 10_000))
def test_backoff_is_bounded(attempt: int) -> None:
    assert 0 <= RetryPolicy(cap=30).delay(attempt) <= 30


@pytest.mark.parametrize(
    ("url", "sent"),
    [
        (f"{BASE}/page2", True),
        ("https://API.example.com:443/page2", True),
        ("http://api.example.com/page2", False),
        ("https://api.example.com:8443/page2", False),
        ("https://evil.example.net/page2", False),
        ("https://api.example.com.evil.net/page2", False),
    ],
)
def test_the_token_stays_on_its_own_host(url: str, sent: bool) -> None:
    script = Script(status(200))
    script.get(url)
    assert ("Authorization" in script.requests[0].headers) is sent


def test_errors_never_show_the_token_or_the_query() -> None:
    script = Script(status(401))
    with pytest.raises(SourceError) as error:
        script.get(f"{BASE}/orders?email=a@example.com")
    assert "s3cret" not in str(error.value)
    assert "a@example.com" not in str(error.value)


def test_a_token_with_a_line_break_is_refused() -> None:
    with pytest.raises(ConfigError, match="not allowed in a header") as error:
        ApiClient(BASE, token=SecretStr("abc\r\nX-Evil: 1"))
    assert "abc" not in str(error.value)


def test_retries_use_the_rate_limit_too() -> None:
    waits: list[float] = []
    limiter = TokenBucket(1, 1, clock=lambda: 0.0, sleep=waits.append)
    Script(status(500), status(500), status(200), limiter=limiter).get()
    assert len(waits) == 2


@pytest.mark.parametrize("body", [b"<html>", b"", b'{"a": 1', b"\xff\xfe\xfa", b"[" * 200_000])
def test_a_body_that_is_not_json(body: bytes) -> None:
    response = httpx2.Response(200, content=body, request=httpx2.Request("GET", f"{BASE}/x"))
    with pytest.raises(SourceError, match="valid JSON"):
        parse_json(response)


class FakeTime:
    def __init__(self) -> None:
        self.now = 100.0

    def sleep(self, seconds: float) -> None:
        self.now += seconds


@given(
    rate=st.floats(0.1, 100),
    capacity=st.integers(1, 10),
    pauses=st.lists(st.floats(0, 5), min_size=2, max_size=40),
)
def test_the_bucket_never_exceeds_its_rate(rate: float, capacity: int, pauses: list[float]) -> None:
    time = FakeTime()
    bucket = TokenBucket(rate, capacity, lambda: time.now, time.sleep)
    stamps = []
    for pause in pauses:
        time.now += pause
        bucket.acquire()
        stamps.append(time.now)
    for start in range(len(stamps)):
        for end in range(start, len(stamps)):
            assert end - start + 1 <= capacity + rate * (stamps[end] - stamps[start]) + 1e-6


def test_bucket_survives_a_clock_that_goes_back_and_bad_settings() -> None:
    ticks = iter([100.0, 100.0, 50.0])
    waits: list[float] = []
    bucket = TokenBucket(1, 1, lambda: next(ticks), waits.append)
    bucket.acquire()
    bucket.acquire()
    assert waits == [1.0]
    with pytest.raises(ValueError, match="rate"):
        TokenBucket(0)


def response(body: Any = None, **headers: str) -> httpx2.Response:
    return httpx2.Response(200, json=body, headers=headers, request=httpx2.Request("GET", f"{BASE}/v1/orders?a=1"))


@pytest.mark.parametrize(
    ("body", "expected"),
    [
        ({"meta": {"next": "abc"}}, ("abc", True)),
        ({"meta": {"next": 17}}, ("17", True)),
        ({"meta": {"next": None}}, (None, True)),
        ({"meta": {"next": ""}}, (None, True)),
        ({"meta": {}}, (None, False)),
        ({"meta": None}, (None, False)),
    ],
)
def test_cursor_forms(body: Any, expected: tuple[str | None, bool]) -> None:
    assert next_page("cursor", "meta.next", response(body), body) == expected


def test_other_pagination_styles() -> None:
    relative = {"next": "/v1/orders?page=b"}
    assert next_page("next_url", "next", response(relative), relative)[0] == f"{BASE}/v1/orders?page=b"
    linked = response([], Link=f'<{BASE}/v1/orders?after=x>; rel="next", <{BASE}/first>; rel="first"')
    assert next_page("link_header", "", linked, [])[0] == f"{BASE}/v1/orders?after=x"
    assert next_page("link_header", "", response([]), []) == (None, True)
    assert next_page("none", "", response([]), []) == (None, True)
    with pytest.raises(SourceError, match="expected text"):
        next_page("cursor", "next", response(), {"next": {"a": 1}})


def test_the_number_zero_ends_paging() -> None:
    assert next_page("cursor", "next", status(200), {"next": 0}) == (None, True)
    assert next_page("cursor", "next", status(200), {"next": "0"}) == ("0", True)


def test_httpx2_does_not_log_our_queries(caplog: pytest.LogCaptureFixture) -> None:
    """A program that logs at INFO would otherwise store every secret parameter."""
    with caplog.at_level("INFO", logger="httpx2"):
        Script(status(200)).get(f"{BASE}/orders?api_key=hunter2")
        with httpx2.Client(transport=httpx2.MockTransport(lambda _: status(200))) as own:
            own.get(f"{BASE}/mine?a=1")
    assert "hunter2" not in caplog.text
    assert f"GET {BASE}/orders " in caplog.text
    assert f"GET {BASE}/mine?a=1 " in caplog.text, "requests of the host program are not touched"


def test_a_number_beyond_decimal_stays_text() -> None:
    response = httpx2.Response(200, content=b'{"a": 1e99999999999999999999, "b": 0.10}')
    assert parse_json(response) == {"a": "1e99999999999999999999", "b": Decimal("0.10")}
