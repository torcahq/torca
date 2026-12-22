import json
import os
import signal
import subprocess
import sys
import threading
import time
from collections.abc import Callable
from pathlib import Path

import pytest

from torca.config.secrets import SecretValue
from torca.host.process import (
    TAIL_CHARS,
    ProcessHost,
    command_line,
    descendants,
    kill_descendants,
    kill_group,
    scrub_env,
)
from torca.redact import REDACTED, Redactor

pytestmark = [
    pytest.mark.skipif(sys.platform == "win32", reason="POSIX process groups"),
    pytest.mark.timeout(120),
]

SECRET = "FAKE" + "-process-secret-31415"
GHP = "ghp_" + "FAKE" + "7" * 32


def py(code: str) -> list[str]:
    return [sys.executable, "-c", code]


def alive(pid: int) -> bool:
    """True while ``pid`` runs; a zombie (exited, not yet reaped) counts as gone."""
    try:
        with open(f"/proc/{pid}/stat") as f:
            return f.read().rsplit(")", 1)[1].split()[0] not in ("Z", "X")
    except FileNotFoundError:
        return False
    except OSError:
        pass
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return True


def wait_until(predicate: Callable[[], bool], timeout: float = 5.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.02)
    return predicate()


@pytest.fixture
def env() -> dict[str, str]:
    return {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "LANG": "C.UTF-8"}


@pytest.fixture
def host() -> ProcessHost:
    redactor = Redactor()
    redactor.register(SECRET)
    return ProcessHost(redactor=redactor)


def test_exit_code_and_pgid(host: ProcessHost, env: dict[str, str], tmp_path: Path) -> None:
    seen: list[int] = []
    code = "import os, sys; print(os.getpid(), os.getpgid(0), os.getsid(0)); sys.exit(3)"
    result = host.run(
        py(code), timeout_s=30, log_path=tmp_path / "run.log", env=env, cwd=tmp_path,
        on_start=seen.append,
    )  # fmt: skip
    assert result.exit_code == 3
    assert result.signal is None
    assert result.timed_out is False
    pid, pgid, sid = (int(x) for x in result.stdout_tail.split())
    assert pid == pgid == sid == result.pgid
    assert seen == [result.pgid]


def test_exit_code_and_foreign_signal(
    host: ProcessHost, env: dict[str, str], tmp_path: Path
) -> None:
    def kill_from_elsewhere(pgid: int) -> None:
        # Another process sends the signal, as an operator or the OOM killer would.
        threading.Timer(0.3, subprocess.run, args=(["kill", "-TERM", str(pgid)],)).start()

    result = host.run(
        py("import time; time.sleep(60)"), timeout_s=30, log_path=tmp_path / "run.log",
        env=env, cwd=tmp_path, on_start=kill_from_elsewhere,
    )  # fmt: skip
    assert result.signal == signal.SIGTERM
    assert result.exit_code is None
    assert result.timed_out is False
    assert "signal=SIGTERM timed_out=false" in (tmp_path / "run.log").read_text()


def test_timeout_kills_grandchildren(
    host: ProcessHost, env: dict[str, str], tmp_path: Path
) -> None:
    code = (
        "import os, subprocess, sys, time\n"
        "p = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(300)'])\n"
        "print(os.getpid(), p.pid, flush=True)\n"
        "time.sleep(300)\n"
    )
    started = time.monotonic()
    result = host.run(py(code), timeout_s=1.5, log_path=tmp_path / "run.log", env=env, cwd=tmp_path)
    assert result.timed_out is True
    assert result.signal == signal.SIGTERM
    assert result.exit_code is None
    child, sleeper = (int(x) for x in result.stdout_tail.split())
    assert wait_until(lambda: not alive(child) and not alive(sleeper))
    # Both went on SIGTERM: no need to wait for the 10 s grace period.
    assert time.monotonic() - started < 8
    assert "timeout after 1.5 s" in (tmp_path / "run.log").read_text()


def test_timeout_kills_setsid_grandchild(
    host: ProcessHost, env: dict[str, str], tmp_path: Path
) -> None:
    # The grandchild leaves the group and the session, like a Bash tool command the agent binary
    # starts with `setsid`; a signal to the group alone would not reach it.
    grandchild = (
        "import os, time; print('grandchild', os.getpid(), os.getsid(0), flush=True);"
        " time.sleep(300)"
    )
    code = (
        "import os, subprocess, sys, time\n"
        f"subprocess.Popen([sys.executable, '-c', {grandchild!r}], start_new_session=True)\n"
        "time.sleep(300)\n"
    )
    result = host.run(py(code), timeout_s=1.5, log_path=tmp_path / "run.log", env=env, cwd=tmp_path)
    assert result.timed_out is True
    _, pid, sid = result.stdout_tail.split()
    assert int(sid) == int(pid) != result.pgid  # it really had its own session
    assert wait_until(lambda: not alive(int(pid)))


def test_timeout_escalates_to_sigkill(env: dict[str, str], tmp_path: Path) -> None:
    code = (
        "import signal, time\n"
        "signal.signal(signal.SIGTERM, signal.SIG_IGN)\n"
        "print('ready', flush=True)\n"
        "time.sleep(300)\n"
    )
    started = time.monotonic()
    result = ProcessHost(term_grace_s=0.5).run(
        py(code), timeout_s=1, log_path=tmp_path / "run.log", env=env, cwd=tmp_path
    )
    assert result.timed_out is True
    assert result.signal == signal.SIGKILL
    assert time.monotonic() - started < 8


def test_leftover_processes_stopped_after_exit(
    host: ProcessHost, env: dict[str, str], tmp_path: Path
) -> None:
    # The command exits at once but leaves a sleeper in its group that holds the output pipes.
    code = (
        "import subprocess, sys\n"
        "p = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(300)'])\n"
        "print(p.pid, flush=True)\n"
    )
    result = host.run(py(code), timeout_s=30, log_path=tmp_path / "run.log", env=env, cwd=tmp_path)
    assert result.exit_code == 0
    assert result.timed_out is False
    assert wait_until(lambda: not alive(int(result.stdout_tail)))
    assert "stopping processes left in group" in (tmp_path / "run.log").read_text()


@pytest.mark.parametrize(
    ("keep_home", "runner_env"),
    [
        pytest.param(False, {}, id="job-home"),
        pytest.param(True, {}, id="kept-home"),
        pytest.param(
            True,
            {
                "ENABLE_CLAUDEAI_MCP_SERVERS": "false",
                "ANTHROPIC_API_KEY": SecretValue("sk-ant-" + "FAKE" + "k" * 20, "env:X"),
            },
            id="runner-env",
        ),
    ],
)
def test_env_scrubbed(
    host: ProcessHost,
    tmp_path: Path,
    keep_home: bool,
    runner_env: dict[str, str | SecretValue],
) -> None:
    base = {
        "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
        "LANG": "C.UTF-8",
        "TERM": "dumb",
        "HOME": str(tmp_path / "real-home"),
        "TMPDIR": "/somewhere/else",
        "GITHUB_TOKEN": "ghp_" + "FAKE" + "1" * 32,
        "SSH_AUTH_SOCK": "/run/agent.sock",
        "PREFECT_API_URL": "http://127.0.0.1:4300/api",
        "PREFECT_API_KEY": "FAKE-prefect-key",
        "PREFECT_HOME": str(tmp_path / "prefect"),
        "PREFECT__FLOW_RUN_ID": "00000000-0000-4000-8000-000000000001",
        "TORCA_TEST_PASSED": "kept",
        "UNRELATED": "dropped",
    }
    job_dir = tmp_path / "job"
    env = scrub_env(
        base,
        runner_env=runner_env,
        pass_env=["TORCA_TEST_PASSED", "NOT_IN_BASE"],
        job_dir=job_dir,
        keep_home=keep_home,
    )
    result = host.run(
        py("import json, os; print(json.dumps(dict(os.environ)))"),
        timeout_s=30, log_path=tmp_path / "run.log", env=env, cwd=tmp_path,
    )  # fmt: skip
    seen = json.loads(result.stdout_tail)
    seen.pop("LC_CTYPE", None)  # Python's own locale coercion (PEP 538) may add it
    seen.pop("__CF_USER_TEXT_ENCODING", None)  # macOS adds it to every process it starts
    for name in ("GITHUB_TOKEN", "SSH_AUTH_SOCK", "UNRELATED", "NOT_IN_BASE"):
        assert name not in seen
    assert not [k for k in seen if k.startswith("PREFECT_")]
    assert seen["TORCA_TEST_PASSED"] == "kept"
    assert seen["TMPDIR"] == str(job_dir / "tmp")
    assert seen["HOME"] == (base["HOME"] if keep_home else str(job_dir / "home"))
    assert Path(seen["TMPDIR"]).is_dir()
    assert Path(seen["HOME"]).is_dir() or keep_home
    expected = {"PATH", "LANG", "TERM", "TMPDIR", "HOME", "TORCA_TEST_PASSED", *runner_env}
    assert set(seen) == expected
    if runner_env:
        assert seen["ENABLE_CLAUDEAI_MCP_SERVERS"] == "false"
        # The child saw the key; its echo in the output was redacted on the way to the log.
        assert seen["ANTHROPIC_API_KEY"] == REDACTED


@pytest.mark.parametrize("name", ["PREFECT_API_URL", "PREFECT_HOME", "SSH_AUTH_SOCK"])
def test_env_refuses_denied_names(tmp_path: Path, name: str) -> None:
    with pytest.raises(ValueError, match=name):
        scrub_env({}, runner_env={}, pass_env=[name], job_dir=tmp_path, keep_home=False)
    with pytest.raises(ValueError, match=name):
        scrub_env({}, runner_env={name: "x"}, pass_env=[], job_dir=tmp_path, keep_home=False)


def test_redaction_in_log_and_tail(host: ProcessHost, env: dict[str, str], tmp_path: Path) -> None:
    code = (
        "import sys\n"
        "secret, ghp = sys.argv[1], sys.argv[2]\n"
        "print('out', secret, flush=True)\n"
        "print('err', secret[:6] + chr(10) + secret[6:], file=sys.stderr, flush=True)\n"
        "print('shape', ghp, file=sys.stderr, flush=True)\n"
    )
    log = tmp_path / "logs" / "run.log"
    result = host.run([*py(code), SECRET, GHP], timeout_s=30, log_path=log, env=env, cwd=tmp_path)
    assert result.exit_code == 0
    text = log.read_text()
    for output in (text, result.stdout_tail, result.stderr_tail):
        assert SECRET not in output
        assert SECRET not in output.replace("\n", "")
        assert GHP not in output
        assert "FAKE" not in output
    assert f"out {REDACTED}" in result.stdout_tail
    assert f"err {REDACTED}" in result.stderr_tail
    assert f"shape {REDACTED}" in result.stderr_tail
    assert text.startswith("[torca] $ ")  # the command line, with its secret argument redacted
    assert REDACTED in text[: text.index("\nout ")]
    assert (log.stat().st_mode & 0o777) == 0o600


def test_large_output_no_deadlock(host: ProcessHost, env: dict[str, str], tmp_path: Path) -> None:
    size = 10 * 1024 * 1024
    code = (
        "import sys\n"
        f"line = 'x' * 1023 + chr(10); n = {size} // 1024\n"
        "for i in range(n):\n"
        "    sys.stdout.write(line); sys.stderr.write(line)\n"
        "    if i == n // 2: sys.stdout.write(sys.argv[1] + chr(10))\n"
    )
    log = tmp_path / "run.log"
    started = time.monotonic()
    result = host.run([*py(code), SECRET], timeout_s=90, log_path=log, env=env, cwd=tmp_path)
    elapsed = time.monotonic() - started
    assert result.exit_code == 0
    assert result.timed_out is False
    assert len(result.stdout_tail) == TAIL_CHARS
    assert len(result.stderr_tail) == TAIL_CHARS
    assert log.stat().st_size >= 2 * size
    with log.open() as f:
        assert not any(SECRET in line for line in f)
    assert elapsed < 60


def test_stdin_is_passed(host: ProcessHost, env: dict[str, str], tmp_path: Path) -> None:
    result = host.run(
        py("import sys; print(sys.stdin.read().upper())"), timeout_s=30,
        log_path=tmp_path / "run.log", env=env, cwd=tmp_path, stdin=b"request",
    )  # fmt: skip
    assert result.stdout_tail.strip() == "REQUEST"


def test_stdin_is_empty_by_default(host: ProcessHost, env: dict[str, str], tmp_path: Path) -> None:
    result = host.run(
        py("import sys; print(repr(sys.stdin.read()))"), timeout_s=30,
        log_path=tmp_path / "run.log", env=env, cwd=tmp_path,
    )  # fmt: skip
    assert result.stdout_tail.strip() == "''"


def test_missing_binary_raises_and_logs(
    host: ProcessHost, env: dict[str, str], tmp_path: Path
) -> None:
    log = tmp_path / "run.log"
    with pytest.raises(FileNotFoundError):
        host.run([str(tmp_path / "no-such-tool")], timeout_s=5, log_path=log, env=env, cwd=tmp_path)
    assert "could not start" in log.read_text()


def test_on_start_error_stops_the_process(
    host: ProcessHost, env: dict[str, str], tmp_path: Path
) -> None:
    pgids: list[int] = []

    def fail(pgid: int) -> None:
        pgids.append(pgid)
        raise RuntimeError("cannot record pgid")

    with pytest.raises(RuntimeError, match="cannot record pgid"):
        host.run(
            py("import time; time.sleep(300)"), timeout_s=60, log_path=tmp_path / "run.log",
            env=env, cwd=tmp_path, on_start=fail,
        )  # fmt: skip
    assert wait_until(lambda: not alive(pgids[0]))


@pytest.mark.skipif(not os.path.exists("/proc/self/stat"), reason="reads /proc")
def test_kill_group_directly(tmp_path: Path) -> None:
    code = (
        "import subprocess, sys, time\n"
        "subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(300)'],"
        " start_new_session=True)\n"
        "time.sleep(300)\n"
    )
    proc = subprocess.Popen(py(code), start_new_session=True)  # noqa: S603 - test command
    try:
        assert wait_until(lambda: _children_of(proc.pid) != [])
        escaped = _children_of(proc.pid)
        assert kill_group(proc.pid, grace_s=2) is True
        proc.wait(timeout=5)
        assert wait_until(lambda: not any(alive(p) for p in escaped))
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait()
    assert kill_group(proc.pid, grace_s=1) is False


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="/proc")
def test_kill_descendants_leaves_the_root(tmp_path: Path) -> None:
    # root -> child -> grandchild in a new session (as the Claude binary starts Bash commands).
    grandchild = "import time; time.sleep(300)  # leftover"
    child = (
        "import subprocess, sys, time\n"
        f"subprocess.Popen([sys.executable, '-c', {grandchild!r}], start_new_session=True)\n"
        "time.sleep(300)\n"
    )
    root_code = f"import subprocess, time\nsubprocess.Popen({py(child)!r})\ntime.sleep(300)\n"
    root = subprocess.Popen(py(root_code))  # noqa: S603 - test command
    try:
        assert wait_until(lambda: len(descendants(root.pid)) == 2)
        tree = descendants(root.pid)
        assert any("# leftover" in (command_line(p) or "") for p in tree)
        assert kill_descendants(root.pid, grace_s=2) is True
        assert wait_until(lambda: not any(alive(p) for p in tree))
        assert root.poll() is None  # the root itself is left alone
        assert kill_descendants(root.pid, grace_s=1) is False
    finally:
        root.kill()
        root.wait()


def test_kill_group_refuses_own_group() -> None:
    with pytest.raises(ValueError, match="refusing"):
        kill_group(os.getpgrp())
    with pytest.raises(ValueError, match="refusing"):
        kill_group(1)


def _children_of(pid: int) -> list[int]:
    found = []
    for entry in os.listdir("/proc"):
        if entry.isdigit():
            try:
                with open(f"/proc/{entry}/stat") as f:
                    fields = f.read().rsplit(")", 1)[1].split()
            except OSError:
                continue
            if int(fields[1]) == pid:
                found.append(int(entry))
    return found


def test_wrap_applied(env: dict[str, str], tmp_path: Path) -> None:
    seen: list[list[str]] = []

    def wrap(argv: list[str]) -> list[str]:
        seen.append(argv)
        return ["/usr/bin/env", "WRAPPED=yes", *argv]

    host = ProcessHost(wrap=wrap)
    log = tmp_path / "run.log"
    code = "import os; print(os.environ.get('WRAPPED'))"
    result = host.run(py(code), timeout_s=30, log_path=log, env=env, cwd=tmp_path)
    assert result.exit_code == 0
    assert result.stdout_tail.strip() == "yes"
    assert seen == [py(code)]
    assert "$ /usr/bin/env WRAPPED=yes" in log.read_text()
