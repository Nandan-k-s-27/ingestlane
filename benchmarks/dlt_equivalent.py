"""The benchmark job written with dlt, to compare time and amount of code.

    uv run --no-project --python 3.12 --with "dlt[filesystem,parquet,sql-database]==1.34.0" --with psutil \
        python -m benchmarks.dlt_equivalent 250000 pyarrow
"""

import json
import os
import sys
import tempfile
import time
from pathlib import Path

from benchmarks.database_to_parquet import fill, usage


def main(rows: int, backend: str) -> None:
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as name:
        folder = Path(name)
        fill(folder / "source.db", rows)
        os.environ["RUNTIME__DLTHUB_TELEMETRY"] = "false"
        import dlt
        from dlt.sources.sql_database import sql_table

        started = time.perf_counter()
        table = sql_table(
            f"sqlite:///{(folder / 'source.db').as_posix()}",
            table="orders",
            chunk_size=50_000,
            backend=backend,
            incremental=dlt.sources.incremental("updated_at"),
        )
        pipeline = dlt.pipeline(
            "benchmark",
            destination=dlt.destinations.filesystem((folder / "out").as_uri()),
            dataset_name="landing",
            pipelines_dir=str(folder / "state"),
        )
        pipeline.run(table, loader_file_format="parquet")
        loaded = pipeline.last_trace.last_normalize_info.row_counts["orders"]
        print(json.dumps({"rows": loaded} | usage(started)))


if __name__ == "__main__":
    main(int(sys.argv[1]), sys.argv[2] if len(sys.argv) > 2 else "sqlalchemy")
