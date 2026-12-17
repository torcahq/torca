from pathlib import Path

import pytest

from torca.config.schema import HostConfig
from torca.host import capabilities
from torca.host.guards import GuardContext, default_guards, run_guards
from torca.host.guards_sandbox import SandboxGuard, mode_works, sandbox_capabilities

OK = (True, "")
NO_BWRAP = (False, "bwrap is not installed")
NO_BUS = (False, "systemd-run failed: Failed to connect to bus")


def ctx(mode: str, tmp_path: Path) -> GuardContext:
    host = HostConfig.model_validate({"name": "h1", "sandbox": {"mode": mode}})
    return GuardContext(host=host, scratch_path=tmp_path, running_jobs=0)


def test_mode_not_working_declines(tmp_path: Path) -> None:
    guard = SandboxGuard(bwrap=lambda: NO_BWRAP, systemd=lambda: OK)
    result = guard.check(ctx("bwrap", tmp_path))
    assert not result.ok
    assert result.hard
    assert result.name == "sandbox"
    assert "bwrap is not installed" in result.detail

    # Both layers are probed; either failing declines. No fallback to `none`.
    both = SandboxGuard(bwrap=lambda: OK, systemd=lambda: NO_BUS).check(
        ctx("bwrap+systemd", tmp_path)
    )
    assert not both.ok
    assert "Failed to connect to bus" in both.detail


def test_mode_working_or_none_passes(tmp_path: Path) -> None:
    def boom() -> tuple[bool, str]:
        raise AssertionError("mode none must not probe")

    assert SandboxGuard(bwrap=boom, systemd=boom).check(ctx("none", tmp_path)).ok
    assert SandboxGuard(bwrap=lambda: OK, systemd=lambda: OK).check(ctx("systemd", tmp_path)).ok


def test_default_guards_include_sandbox(tmp_path: Path) -> None:
    names = [g.name for g in default_guards(tmp_path)]
    assert "sandbox" in names


def test_guard_runs_in_run_guards(tmp_path: Path) -> None:
    [result] = run_guards(ctx("bwrap", tmp_path), [SandboxGuard(bwrap=lambda: NO_BWRAP)])
    assert not result.ok


def test_capability_published() -> None:
    assert sandbox_capabilities("bwrap", bwrap=lambda: OK) == {"sandbox:bwrap"}
    assert sandbox_capabilities("systemd", systemd=lambda: OK) == {"sandbox:systemd"}
    assert sandbox_capabilities("bwrap+systemd", bwrap=lambda: OK, systemd=lambda: OK) == {
        "sandbox:bwrap+systemd",
        "sandbox:bwrap",
        "sandbox:systemd",
    }
    # Not working, or `none`: nothing is published, so a route requiring it does not match.
    assert sandbox_capabilities("bwrap", bwrap=lambda: NO_BWRAP) == set()
    assert sandbox_capabilities("bwrap+systemd", bwrap=lambda: OK, systemd=lambda: NO_BUS) == set()
    assert sandbox_capabilities("none") == set()


def test_capabilities_of_adds_sandbox(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        "torca.host.capabilities.sandbox_capabilities",
        lambda mode: sandbox_capabilities(mode, bwrap=lambda: OK),
    )
    host = HostConfig.model_validate({"name": "h1", "sandbox": {"mode": "bwrap"}})
    assert "sandbox:bwrap" in capabilities.capabilities_of(host)
    plain = HostConfig.model_validate({"name": "h1"})
    assert not any(c.startswith("sandbox:") for c in capabilities.capabilities_of(plain))


def test_declared_sandbox_capability_dropped(monkeypatch: pytest.MonkeyPatch) -> None:
    # A hand-written `sandbox:` in host.toml must not stand in for a working probe.
    monkeypatch.setattr(
        "torca.host.capabilities.sandbox_capabilities",
        lambda mode: sandbox_capabilities(mode, bwrap=lambda: NO_BWRAP),
    )
    for mode in ("none", "bwrap"):
        host = HostConfig.model_validate(
            {
                "name": "h1",
                "capabilities": ["sandbox:bwrap", "sandbox:systemd", "gpu"],
                "sandbox": {"mode": mode},
            }
        )
        caps = capabilities.capabilities_of(host)
        assert "gpu" in caps
        assert not any(c.startswith("sandbox:") for c in caps)


def test_mode_works_joins_reasons() -> None:
    assert mode_works("bwrap+systemd", bwrap=lambda: NO_BWRAP, systemd=lambda: NO_BUS) == (
        False,
        f"{NO_BUS[1]}; {NO_BWRAP[1]}",
    )


def test_host_config_sandbox_keys() -> None:
    host = HostConfig.model_validate(
        {
            "name": "h1",
            "sandbox": {
                "mode": "bwrap+systemd",
                "memory_max": "4G",
                "cpu_quota": "200%",
                "tasks_max": 512,
            },
        }
    )
    assert host.sandbox.mode == "bwrap+systemd"
    assert HostConfig.model_validate({"name": "h1"}).sandbox.mode == "none"
    for bad in ({"mode": "docker"}, {"memory_max": "lots"}, {"cpu_quota": "2"}, {"tasks_max": 0}):
        with pytest.raises(ValueError, match="sandbox"):
            HostConfig.model_validate({"name": "h1", "sandbox": bad})
