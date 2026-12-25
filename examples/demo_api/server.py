"""A partner API to try ingestlane against. Standard library only, and misbehaving on purpose.

    python examples/demo_api/server.py --orders 2000 --flaky

It needs a bearer token, pages with a cursor, filters by updated_at, and holds a few invalid orders. With
--flaky it also answers some requests with 429 or 503.
"""

import argparse
import base64
import json
import random
import sys
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import parse_qs, urlsplit

TOKEN = "demo-token"
START = datetime(2026, 1, 1, tzinfo=UTC)


def make_orders(count: int, invalid_every: int = 97) -> list[dict[str, Any]]:
    """Every fourth order shares its timestamp with the one before, as real systems do."""
    orders = []
    for number in range(count):
        updated = START + timedelta(minutes=number - (number % 4 == 3))
        amount: object = round(5 + (number * 37 % 5000) / 100, 2)
        if invalid_every and number % invalid_every == invalid_every - 1:
            amount = "unknown"
        orders.append(
            {
                "order_id": f"O{number:07d}",
                "customer_id": f"C{number % 211:04d}",
                "amount": amount,
                "updated_at": updated.isoformat().replace("+00:00", "Z"),
            }
        )
    return orders


class DemoServer(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(
        self, orders: list[dict[str, Any]], port: int = 0, failure_rate: float = 0.0, seed: int = 7
    ) -> None:
        super().__init__(("127.0.0.1", port), Handler)
        self.orders = orders
        self.failure_rate = failure_rate
        self.random = random.Random(seed)
        self.requests = 0

    def handle_error(self, request: Any, client_address: Any) -> None:
        """A client that was killed is part of the demonstration, not a problem of the server."""
        if not isinstance(sys.exception(), ConnectionError):
            super().handle_error(request, client_address)

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self.server_address[1]}"


class Handler(BaseHTTPRequestHandler):
    server: DemoServer
    protocol_version = "HTTP/1.1"

    def log_message(self, format: str, *args: object) -> None:  # noqa: A002 - the base class names it
        pass

    def do_GET(self) -> None:
        self.server.requests += 1
        url = urlsplit(self.path)
        if url.path != "/v1/orders":
            return self._send(404, {"error": "not found"})
        if self.headers.get("Authorization") != f"Bearer {TOKEN}":
            return self._send(401, {"error": "bad token"})
        if self.server.random.random() < self.server.failure_rate:
            status = self.server.random.choice([429, 503])
            return self._send(status, {"error": "try later"}, {"Retry-After": "0"} if status == 429 else {})
        query = {name: values[0] for name, values in parse_qs(url.query).items()}
        try:
            after = json.loads(base64.urlsafe_b64decode(query["cursor"])) if "cursor" in query else ["", ""]
            limit = min(int(query.get("limit", "100")), 1000)
        except ValueError:
            return self._send(400, {"error": "bad cursor"})
        since = query.get("updated_since", "")
        found = sorted(
            (order["updated_at"], order["order_id"], position)
            for position, order in enumerate(self.server.orders)
            if order["updated_at"] >= since and [order["updated_at"], order["order_id"]] > after
        )
        page = found[:limit]
        more = len(found) > limit
        cursor = base64.urlsafe_b64encode(json.dumps(page[-1][:2]).encode()).decode() if more else None
        return self._send(
            200,
            {"data": [self.server.orders[position] for *_, position in page], "meta": {"next_cursor": cursor}},
        )

    def _send(self, status: int, body: object, headers: dict[str, str] | None = None) -> None:
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        for name, value in (headers or {}).items():
            self.send_header(name, value)
        self.end_headers()
        self.wfile.write(data)


@contextmanager
def running(orders: list[dict[str, Any]], failure_rate: float = 0.0) -> Iterator[DemoServer]:
    """Serve on a free port for the length of a `with` block."""
    server = DemoServer(orders, failure_rate=failure_rate)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield server
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


def main() -> None:
    parser = argparse.ArgumentParser(description="Demo partner API")
    parser.add_argument("--port", type=int, default=8099)
    parser.add_argument("--orders", type=int, default=2000)
    parser.add_argument("--flaky", action="store_true", help="fail one request in five")
    args = parser.parse_args()
    server = DemoServer(make_orders(args.orders), args.port, 0.2 if args.flaky else 0.0)
    print(f"{args.orders} orders at {server.url}/v1/orders, token {TOKEN!r}. Ctrl+C stops.", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
