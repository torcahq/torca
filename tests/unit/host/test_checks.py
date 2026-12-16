from collections.abc import Callable
from pathlib import Path

import pytest

from torca.config.schema import HostConfig
from torca.host.checks import HostCheck, accepting, blocked_runners, host_checks
from torca.host.guards import GuardContext, GuardResult
from torca.plugins import RunnerProbe


class Pass:
    name = "g"

    def check(self, ctx: GuardContext) -> GuardResult:
        return GuardResult(name="g", ok=True)


def cfg(scratch: Path) -> HostConfig:
    return HostConfig.model_validate({"name": "h1", "scratch": str(scratch)})


def good() -> RunnerProbe:
    return RunnerProbe(available=True, version="1", authenticated=True)


def run(
    tmp_path: Path,
    *,
    ping: bool = True,
    scratch: Path | None = None,
    probes: dict[str, Callable[[], RunnerProbe]] | None = None,
    state: str = "state",
) -> list[HostCheck]:
    out = host_checks(
        cfg(scratch or tmp_path / "scratch"),
        prefect_ping=lambda: ping,
        probe={"claude": good, "codex": good} if probes is None else probes,
        state_dir=tmp_path / state,
        guards=[Pass()],
    )
    assert all(isinstance(r, HostCheck) for r in out)
    return out  # type: ignore[return-value]


def failing(results: list[HostCheck]) -> dict[str, HostCheck]:
    return {r.name: r for r in results if not r.ok}


def test_host_checks_all_good(tmp_path: Path) -> None:
    results = run(tmp_path)
    assert not failing(results)
    names = {r.name for r in results}
    assert {"prefect", "scratch", "git", "g", "runner_present:claude", "runner_auth:codex"} <= names
    assert accepting(results)
    assert not blocked_runners(results)


def test_host_checks_hard_and_soft(tmp_path: Path) -> None:
    # Unreachable Prefect is hard for the host.
    bad = run(tmp_path, ping=False)
    assert set(failing(bad)) == {"prefect"}
    assert failing(bad)["prefect"].hard
    assert not accepting(bad)

    # Unwritable scratch (a file where the directory should be) is hard.
    blocker = tmp_path / "file"
    blocker.write_text("x")
    bad = run(tmp_path, scratch=blocker / "sub")
    assert set(failing(bad)) == {"scratch"}
    assert not accepting(bad)

    # A logged-out runner is hard for that runner only.
    def out() -> RunnerProbe:
        return RunnerProbe(available=True, authenticated=False, detail="run login")

    mixed = run(tmp_path, probes={"claude": good, "codex": out}, state="s2")
    assert set(failing(mixed)) == {"runner_auth:codex"}
    assert failing(mixed)["runner_auth:codex"].runner == "codex"
    assert accepting(mixed)
    assert blocked_runners(mixed) == {"codex"}


def test_prefect_ping_raising_is_hard(tmp_path: Path) -> None:
    def boom() -> bool:
        raise ConnectionError("refused")

    out = host_checks(
        cfg(tmp_path / "s"), prefect_ping=boom, probe={}, state_dir=tmp_path / "st", guards=[]
    )
    assert not accepting(out)
    assert "refused" in out[0].detail


def test_missing_runner_is_scoped(tmp_path: Path) -> None:
    gone = {"claude": lambda: RunnerProbe(available=False, detail="not installed")}
    results = run(tmp_path, probes=gone, state="s3")
    assert set(failing(results)) == {"runner_present:claude"}
    assert blocked_runners(results) == {"claude"}


def test_git_missing_is_hard(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("PATH", str(tmp_path / "empty"))
    results = run(tmp_path)
    assert "git" in failing(results)
    assert not accepting(results)
