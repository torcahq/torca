"""Print the test modules of one CI shard, so a slow suite can run as several parallel jobs.

    python3 scripts/ci_shard.py tests/integration 2 4     # shard 2 of 4
    python3 scripts/ci_shard.py --own-job                 # the modules that no shard has

Every ``test_*.py`` under the folder goes to exactly one shard, except those in :data:`OWN_JOB`,
which the CI job ``load`` runs. Modules are spread by their
running time in ``tests/ci_durations.json`` (seconds, measured with ``--durations=0``): the
longest first, each to the shard with the least time so far. A module that is not in the file
counts as :data:`DEFAULT_S`, so a new test module is never left out; refresh the file when the
shards drift apart (CONTRIBUTING.md, "CI shards").

Standard library only: CI runs it before the project is installed.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

DURATIONS = Path(__file__).resolve().parent.parent / "tests" / "ci_durations.json"
DEFAULT_S = 60.0
OWN_JOB = frozenset(
    {"tests/integration/test_load_burst.py", "tests/integration/test_version_compat.py"}
)
"""Modules that alone take longer than a whole shard (one test holds a runner for minutes), or
that need what only the job ``load`` has: ``test_version_compat`` needs the release tags."""


def shards(modules: list[str], times: dict[str, float], count: int) -> list[list[str]]:
    """``modules`` split into ``count`` lists of about equal total time; stable for equal input."""
    load = [0.0] * count
    out: list[list[str]] = [[] for _ in range(count)]
    for module in sorted(modules, key=lambda m: (-times.get(m, DEFAULT_S), m)):
        index = min(range(count), key=lambda i: (load[i], i))
        out[index].append(module)
        load[index] += times.get(module, DEFAULT_S)
    return [sorted(s) for s in out]


def main(argv: list[str]) -> int:
    if argv == ["--own-job"]:
        print(" ".join(sorted(OWN_JOB)))
        return 0
    if len(argv) != 3:
        print("usage: ci_shard.py FOLDER SHARD COUNT | --own-job", file=sys.stderr)
        return 2
    folder, shard, count = Path(argv[0]), int(argv[1]), int(argv[2])
    if not 1 <= shard <= count:
        print(f"shard must be 1..{count}", file=sys.stderr)
        return 2
    modules = sorted({p.as_posix() for p in folder.glob("test_*.py")} - OWN_JOB)
    if not modules:
        print(f"no test modules in {folder}", file=sys.stderr)
        return 2
    times = json.loads(DURATIONS.read_text(encoding="utf-8")) if DURATIONS.exists() else {}
    print(" ".join(shards(modules, times, count)[shard - 1]))
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
