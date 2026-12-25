"""Kill a run in the middle, run it again, and count.

uv run python -m examples.crash_demo
"""

import json
import os
import subprocess
import sys
import tempfile
import time
from collections import Counter
from datetime import datetime, timedelta
from pathlib import Path

import pyarrow.parquet as pq

from examples.demo_api.server import TOKEN, make_orders, running
from ingestlane import load_pipeline

DEFINITION = Path(__file__).parent / "partner_orders.yml"
ORDERS = 1000


def main() -> int:
    orders = make_orders(ORDERS)
    valid = {order["order_id"] for order in orders if order["amount"] != "unknown"}
    with tempfile.TemporaryDirectory() as name, running(orders, failure_rate=0.2) as server:
        folder = Path(name)
        definition = folder / "orders.yml"
        text = DEFINITION.read_text(encoding="utf-8")
        definition.write_text(text.replace("http://127.0.0.1:8099", server.url), encoding="utf-8")
        command = [sys.executable, "-m", "ingestlane", "run", str(definition), "--log-json"]
        environment = os.environ | {"PARTNER_API_TOKEN": TOKEN}

        print(f"The API holds {ORDERS} orders, {ORDERS - len(valid)} of them invalid. One request in five fails.")
        first = subprocess.Popen(command, cwd=folder, env=environment, stderr=subprocess.PIPE, text=True)
        assert first.stderr is not None
        written = 0
        for line in first.stderr:
            written += json.loads(line)["event"] == "batch_written"
            if written == 7:
                break
        first.kill()
        first.communicate()
        rows, _ = count(folder)
        print(f"Killed after {written} batches. On disk: {rows.total()} rows.")

        started = time.perf_counter()
        subprocess.run(command, cwd=folder, env=environment, check=True, capture_output=True)
        print(f"Same command again, {time.perf_counter() - started:.0f} seconds.")
        rows, rejected = count(folder)

    overlap = load_pipeline(DEFINITION).cursor.overlap
    newest = max(order["updated_at"] for order in orders)
    recent = {order["order_id"] for order in orders if older_by(order["updated_at"], newest) < overlap}
    repeated = {order for order, times in rows.items() if times > 1}
    print(f"Valid orders delivered: {len(rows)} of {len(valid)}. Missing: {len(valid - set(rows))}.")
    print(f"Rejected with a reason: {rejected} of {ORDERS - len(valid)}.")
    print(f"Delivered twice: {len(repeated)}, all within the last {overlap}. That is `overlap` at work.")
    correct = set(rows) == valid and rejected == ORDERS - len(valid) and repeated <= recent
    print("Correct." if correct else "WRONG.")
    return 0 if correct else 1


def older_by(value: str, newest: str) -> timedelta:
    return datetime.fromisoformat(newest) - datetime.fromisoformat(value)


def count(folder: Path) -> tuple[Counter[str], int]:
    root = folder / "landing" / "partner_orders"
    rows: Counter[str] = Counter()
    for path in root.glob("ingest_window=*/*.parquet"):
        rows.update(pq.ParquetFile(path).read(["order_id"])["order_id"].to_pylist())
    return rows, sum(len(path.read_text().splitlines()) for path in root.glob("_rejects/*/*.jsonl"))


if __name__ == "__main__":
    sys.exit(main())
