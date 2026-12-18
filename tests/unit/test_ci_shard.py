"""``scripts/ci_shard.py``: every test module lands in exactly one CI shard, balanced by time."""

from __future__ import annotations

import importlib.util
import json
import subprocess
import sys
from pathlib import Path
from types import ModuleType

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "scripts" / "ci_shard.py"


def _load() -> ModuleType:
    spec = importlib.util.spec_from_file_location("ci_shard", SCRIPT)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


ci_shard = _load()


def test_every_module_in_exactly_one_shard() -> None:
    modules = [f"m{i}.py" for i in range(10)]
    out = ci_shard.shards(modules, {"m3.py": 500.0}, 3)
    flat = [m for shard in out for m in shard]
    assert sorted(flat) == sorted(modules)
    assert len(flat) == len(set(flat))


def test_balanced_by_time_longest_first() -> None:
    times = {"a.py": 300.0, "b.py": 200.0, "c.py": 100.0, "d.py": 100.0}
    out = ci_shard.shards(list(times), times, 2)
    totals = sorted(sum(times[m] for m in shard) for shard in out)
    assert totals == [300.0, 400.0]


def test_unknown_module_gets_the_default_weight() -> None:
    out = ci_shard.shards(["new.py", "known.py"], {"known.py": ci_shard.DEFAULT_S * 3}, 2)
    assert sorted(out) == [["known.py"], ["new.py"]]


def test_the_real_suites_split_without_loss() -> None:
    for folder, count in (("tests/integration", 3), ("tests/chaos", 2)):
        found = sorted(p.relative_to(ROOT).as_posix() for p in (ROOT / folder).glob("test_*.py"))
        printed: list[str] = []
        for shard in range(1, count + 1):
            done = subprocess.run(  # noqa: S603 - our own script
                [sys.executable, str(SCRIPT), folder, str(shard), str(count)],
                cwd=ROOT,
                capture_output=True,
                text=True,
                check=True,
            )
            printed += done.stdout.split()
        assert sorted(printed) == found, folder


def test_durations_file_names_only_existing_modules() -> None:
    times = json.loads((ROOT / "tests" / "ci_durations.json").read_text(encoding="utf-8"))
    missing = [m for m in times if not (ROOT / m).exists()]
    assert missing == []
