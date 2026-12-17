"""Extra reconcile steps (:mod:`torca.core.reconcile_steps`): discovery, one call per pass, error
isolation and notices. Steps live in a throwaway package on ``sys.path``."""

from __future__ import annotations

import itertools
import sys
from collections.abc import Iterator
from pathlib import Path

import pytest

from tests.unit.core.test_reconcile import T0, Env, env
from torca.core import reconcile_steps
from torca.core.reconcile_steps import StepContext
from torca.plugins import Notification

__all__ = ["env"]  # keeps the imported fixture from looking unused

_names = itertools.count()

CALLS: list[StepContext] = []
"""What the counting step saw; the step modules import this test module to append to it."""

COUNTING = f"""
from {__name__} import CALLS

def step(ctx):
    CALLS.append(ctx)
"""

FAILING = """
def step(ctx):
    raise RuntimeError("forge is unreachable")
"""

NOTICE = """
from torca.plugins import Notification

def step(ctx):
    ctx.notice(Notification(
        kind="flag", severity="info", title="step says hello", subject="example-org/app",
        dedup_key="step_hello:example-org/app",
    ))
    ctx.repair("step_hello", "example-org/app", "said hello")
"""


@pytest.fixture
def steps(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[dict[str, str]]:
    """A fresh step package (unique name, so ``sys.modules`` never caches across tests); fill
    the returned dict ``{module name: source}`` before the pass."""
    package = f"torca_test_steps_{next(_names)}"
    root = tmp_path / "steps_path"
    (root / package).mkdir(parents=True)
    (root / package / "__init__.py").write_text("")
    monkeypatch.syspath_prepend(str(root))
    monkeypatch.setattr(reconcile_steps, "STEPS_PACKAGE", package)
    CALLS.clear()
    yield _Writer(root / package)
    for name in [m for m in sys.modules if m == package or m.startswith(f"{package}.")]:
        del sys.modules[name]


class _Writer(dict[str, str]):
    """Writes each module it is given into the step package."""

    def __init__(self, directory: Path) -> None:
        super().__init__()
        self._dir = directory

    def __setitem__(self, name: str, source: str) -> None:
        super().__setitem__(name, source)
        (self._dir / f"{name}.py").write_text(source)


def test_no_steps_pass_unchanged(env: Env) -> None:
    # The real package's steps do nothing on a pass without a code store: no repair, no skip.
    assert "torca.core.steps.repos_prune" in reconcile_steps.step_modules()
    out = env.reconcile()
    assert out.repairs == []
    assert out.skipped == []


def test_steps_discovered_sorted_and_private_skipped(steps: dict[str, str]) -> None:
    steps["zeta"] = COUNTING
    steps["alpha"] = COUNTING
    steps["_helpers"] = FAILING
    package = reconcile_steps.STEPS_PACKAGE
    assert reconcile_steps.step_modules() == [f"{package}.alpha", f"{package}.zeta"]


def test_step_called_once_per_pass(env: Env, steps: dict[str, str]) -> None:
    steps["count"] = COUNTING
    env.reconcile()
    assert len(CALLS) == 1
    ctx = CALLS[0]
    assert ctx.now == T0
    assert ctx.deps.store is env.store

    env.advance(60)
    env.reconcile()
    assert len(CALLS) == 2


def test_failing_step_skipped_and_reported(env: Env, steps: dict[str, str]) -> None:
    steps["a_fails"] = FAILING
    steps["b_counts"] = COUNTING
    steps["c_broken_import"] = "import torca_no_such_module\n"
    steps["d_no_step"] = "X = 1\n"

    out = env.reconcile()

    package = reconcile_steps.STEPS_PACKAGE
    assert len(CALLS) == 1  # the step after a failing one still runs
    assert out.skipped[0] == f"step {package}.a_fails: forge is unreachable"
    assert [s.split(":")[0] for s in out.skipped] == [
        f"step {package}.a_fails",
        f"step {package}.c_broken_import",
        f"step {package}.d_no_step",
    ]
    assert out.as_dict()["skipped"] == out.skipped


def test_step_can_send_notice(env: Env, steps: dict[str, str]) -> None:
    steps["hello"] = NOTICE

    first = env.reconcile()
    sent = env.notifier.sent()
    assert [(n.kind, n.title) for n in sent] == [("flag", "step says hello")]
    assert isinstance(sent[0], Notification)
    assert first.kinds() == ["step_hello"]
    assert env.events() == ["reconcile.step_hello"]

    env.reconcile()  # the repair event is deduplicated by kind and ref
    assert env.events() == ["reconcile.step_hello"]
