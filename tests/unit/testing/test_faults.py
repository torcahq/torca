import signal
import sys
from pathlib import Path

import pytest

from torca.host.process import ProcessHost, scrub_env
from torca.redact import Redactor
from torca.testing.faults import ENV_VAR, FaultInjected, hit

CODE = (
    "from torca.testing.faults import hit\n"
    "print('before', flush=True)\nhit('p.one')\nprint('after')\n"
)


def run_child(tmp_path: Path, faults: str | None) -> tuple[int | None, int | None, str]:
    env = scrub_env(
        {"PATH": "/usr/bin:/bin"}, runner_env={}, pass_env=[], job_dir=tmp_path, keep_home=False
    )
    if faults is not None:
        env[ENV_VAR] = faults
    done = ProcessHost(redactor=Redactor(), term_grace_s=1).run(
        [sys.executable, "-I", "-c", CODE],
        timeout_s=30,
        log_path=tmp_path / "log.txt",
        env=env,
        cwd=tmp_path,
    )
    return done.exit_code, done.signal, done.stdout_tail


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX signals")
def test_fault_kill_in_subprocess(tmp_path: Path) -> None:
    code, sig, out = run_child(tmp_path, '{"p.one": "kill"}')
    assert (code, sig) == (None, signal.SIGKILL)
    assert "before" in out
    assert "after" not in out


def test_fault_unset_is_noop(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.delenv(ENV_VAR, raising=False)
    hit("anything")
    monkeypatch.setenv(ENV_VAR, "")
    hit("anything")
    monkeypatch.setenv(ENV_VAR, '{"other.point": "raise"}')
    hit("p.one")  # a plan for another point does nothing
    assert run_child(tmp_path, None) == (0, None, "before\nafter\n")


def test_fault_raise_and_sleep(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(ENV_VAR, '{"a": "raise", "b": "sleep:0.2"}')
    with pytest.raises(FaultInjected, match="a"):
        hit("a")
    hit("b")


def test_fault_sleep_waits(monkeypatch: pytest.MonkeyPatch) -> None:
    import time

    monkeypatch.setenv(ENV_VAR, '{"b": "sleep:0.3"}')
    started = time.monotonic()
    hit("b")
    assert time.monotonic() - started >= 0.3


@pytest.mark.parametrize(
    ("value", "match"),
    [
        ("{not json", "not valid JSON"),
        ("[1]", "JSON object"),
        ('{"a": "boom"}', "unknown fault"),
        ('{"a": "sleep:x"}', "bad fault action"),
    ],
)
def test_fault_bad_plan_is_loud(monkeypatch: pytest.MonkeyPatch, value: str, match: str) -> None:
    monkeypatch.setenv(ENV_VAR, value)
    with pytest.raises(ValueError, match=match):
        hit("a")
