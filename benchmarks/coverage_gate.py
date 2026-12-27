"""Fail if the parts that must not lose data are not well tested. The command line is deliberately not included.

python benchmarks/coverage_gate.py coverage.json
"""

import json
import sys
from pathlib import Path

GATED = ("runner.py", "validation.py", "storage.py", "codec.py", "sources", "http", "destinations", "checkpoints")
MINIMUM = 90.0


def main(report: Path) -> int:
    files = json.loads(report.read_text(encoding="utf-8"))["files"]
    failed = False
    for part in GATED:
        found = [data["summary"] for name, data in files.items() if f"/ingestlane/{part}" in Path(name).as_posix()]
        total = sum(item["num_statements"] + item["num_branches"] for item in found)
        covered = sum(item["covered_lines"] + item["covered_branches"] for item in found)
        percent = 100 * covered / total if total else 0.0
        failed |= percent < MINIMUM
        print(f"{part:<16} {percent:5.1f}%  {'ok' if percent >= MINIMUM else f'below {MINIMUM:.0f}%'}")
    return int(failed)


if __name__ == "__main__":
    sys.exit(main(Path(sys.argv[1])))
