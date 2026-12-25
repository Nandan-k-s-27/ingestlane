"""Rows per second and peak memory, from a database table to Parquet files.

    uv run --with psutil python -m benchmarks.database_to_parquet 1000000 3000000

Each size runs in its own process, because peak memory never goes down inside one. The source is a local SQLite
file, so no network is measured.
"""

import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import time
from pathlib import Path


def fill(path: Path, rows: int) -> None:
    connection = sqlite3.connect(path)
    connection.execute("PRAGMA synchronous = OFF")
    connection.execute(
        "CREATE TABLE orders "
        "(order_id INTEGER PRIMARY KEY, customer TEXT, amount NUMERIC(12,2), updated_at TIMESTAMP)"
    )
    connection.execute(
        "WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i + 1 FROM n WHERE i + 1 < ?) "
        "INSERT INTO orders SELECT i, 'customer-' || (i % 5000), (i % 100000) / 100.0, "
        "strftime('%Y-%m-%d %H:%M:%S', 1767225600 + i / 4, 'unixepoch') || '.000000' FROM n",
        (rows,),
    )
    connection.execute("CREATE INDEX orders_paging ON orders (updated_at, order_id)")
    connection.commit()
    connection.close()


def measure(folder: Path) -> None:
    """Runs in the child process."""
    import structlog

    from ingestlane import parse_pipeline, run_pipeline
    from ingestlane.checkpoints import SqliteCheckpoints

    structlog.configure(wrapper_class=structlog.make_filtering_bound_logger(40))
    os.environ["DSN"] = f"sqlite:///{(folder / 'source.db').as_posix()}"
    pipeline = parse_pipeline(
        {
            "name": "benchmark",
            "source": {"type": "database", "dsn": {"env": "DSN"}, "table": "orders", "batch_size": 50_000},
            "cursor": {"field": "updated_at", "initial": "2026-01-01T00:00:00Z"},
            "key": ["order_id"],
            "columns": {
                "order_id": "integer",
                "customer": "string",
                "amount": "decimal(12,2)",
                "updated_at": "timestamp",
            },
            "destination": {"type": "object_storage", "url": str(folder / "out")},
        }
    )
    started = time.perf_counter()
    summary = run_pipeline(pipeline, checkpoints=SqliteCheckpoints(folder / "state"))
    print(json.dumps({"rows": summary.rows} | usage(started)))


def usage(started: float) -> dict[str, float]:
    """Wall time, processor time and peak memory of this process."""
    import psutil

    seconds, cpu = time.perf_counter() - started, time.process_time()
    if sys.platform == "win32":
        # Committed memory. The working set shrinks whenever Windows needs the memory for something else.
        peak = psutil.Process().memory_info().peak_pagefile
    else:
        import resource

        peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024
    return {"seconds": round(seconds, 1), "cpu": round(cpu, 1), "peak_mb": round(peak / 2**20)}


def main(sizes: list[int]) -> None:
    print("| Rows | Seconds | CPU seconds | Rows per second | Peak memory |\n|---|---|---|---|---|")
    for rows in sizes:
        with tempfile.TemporaryDirectory() as folder:
            fill(Path(folder) / "source.db", rows)
            command = [sys.executable, "-m", "benchmarks.database_to_parquet", "--child", folder]
            result = json.loads(subprocess.run(command, check=True, capture_output=True, text=True).stdout)
        if result["rows"] != rows:
            raise SystemExit(f"expected {rows} rows, got {result['rows']}")
        rate = round(rows / result["seconds"], -2)
        print(
            f"| {rows:,} | {result['seconds']} | {result['cpu']} | {rate:,.0f} | {result['peak_mb']} MB |",
            flush=True,
        )


if __name__ == "__main__":
    if sys.argv[1:2] == ["--child"]:
        measure(Path(sys.argv[2]))
    else:
        main([int(value) for value in sys.argv[1:]] or [1_000_000])
