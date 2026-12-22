"""Running agent, verify and hook processes on a host (SPEC §5.2 ProcessHost, §10.3).

:class:`ProcessHost` starts a command in its own session and process group, writes both output
streams, redacted, into one log file per run, keeps a redacted tail of each stream, and enforces a
timeout that cannot leak processes: SIGTERM to the group and to every descendant, a grace period (10
s), then SIGKILL.

Why descendants as well as the group: the Claude Code binary starts each Bash tool command with
``setsid``, so those commands leave the agent's process group (M0 spike, ``docs/agent-sdk-notes.md``
check 1). They are found by walking the process tree from the group's members before any signal is
sent.

:func:`scrub_env` builds the allow-list environment of SPEC §10.3.
"""

from __future__ import annotations

import codecs
import contextlib
import os
import shlex
import shutil
import signal
import subprocess
import threading
import time
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import IO

from torca.config.secrets import SecretValue
from torca.redact import Redactor, StreamRedactor, get_redactor

__all__ = [
    "ALLOWED_ENV",
    "TAIL_CHARS",
    "TERM_GRACE_S",
    "ProcessHost",
    "ProcessResult",
    "command_line",
    "descendants",
    "kill_descendants",
    "kill_group",
    "scrub_env",
]

TERM_GRACE_S = 10.0
"""Seconds between SIGTERM and SIGKILL. The spike saw the agent binary clean up within 3 s of
SIGTERM."""

TAIL_CHARS = 64 * 1024
"""Size of the stdout and stderr tails kept in :class:`ProcessResult` (characters of redacted
text)."""

ALLOWED_ENV = ("PATH", "LANG", "TERM")
"""Variables copied from the base environment. ``TMPDIR`` and ``HOME`` are set by
:func:`scrub_env`."""

_DENIED_PREFIXES = ("PREFECT_",)
_DENIED_NAMES = frozenset({"SSH_AUTH_SOCK"})
_POLL_S = 0.05
_KILL_WAIT_S = 2.0
_DRAIN_S = 5.0
_READ_SIZE = 64 * 1024
_LOG_LINE_MAX = 64 * 1024


@dataclass(frozen=True)
class ProcessResult:
    """What a finished process left behind.

    ``exit_code`` is None when the process was ended by a signal; ``signal`` is then the signal
    number. ``timed_out`` is True only when ProcessHost itself stopped the process at the timeout; a
    signal from any other process leaves it False. The tails are redacted.
    """

    exit_code: int | None
    signal: int | None
    timed_out: bool
    stdout_tail: str
    stderr_tail: str
    pgid: int


# ------------------------------------------------------------------------------------- environment


def scrub_env(
    base: Mapping[str, str],
    *,
    runner_env: Mapping[str, str | SecretValue],
    pass_env: Iterable[str],
    job_dir: Path,
    keep_home: bool,
) -> dict[str, str]:
    """Build the allow-list environment for an agent, verify or hook process (SPEC §10.3).

    Keeps only ``PATH``, ``LANG`` and ``TERM`` from ``base``, then the variables named in
    ``pass_env`` (those missing from ``base`` are skipped), then ``runner_env`` (a runner's own
    variables, for example a resolved API key or ``ENABLE_CLAUDEAI_MCP_SERVERS``). Everything else,
    including forge and tracker tokens, every ``PREFECT_*`` setting and ``SSH_AUTH_SOCK``, is left
    out.

    ``TMPDIR`` is ``job_dir/tmp``. ``HOME`` is ``job_dir/home`` unless ``keep_home`` is true, in
    which case it is the ``HOME`` of ``base`` (the service user's own home, for runners that use the
    agent's existing login). Both folders are created (mode 0700) if missing.

    Raises ValueError if ``pass_env`` or ``runner_env`` names a ``PREFECT_*`` variable or
    ``SSH_AUTH_SOCK``: those never reach a job's processes.
    """
    pass_names = list(pass_env)
    for name in [*pass_names, *runner_env]:
        if name in _DENIED_NAMES or name.startswith(_DENIED_PREFIXES):
            raise ValueError(f"{name} may not be passed to a job's processes")

    env = {k: base[k] for k in ALLOWED_ENV if k in base}
    for name in pass_names:
        if name in base:
            env[name] = base[name]
    for name, value in runner_env.items():
        env[name] = value.get_secret_value() if isinstance(value, SecretValue) else value

    tmp = Path(job_dir) / "tmp"
    tmp.mkdir(mode=0o700, parents=True, exist_ok=True)
    env["TMPDIR"] = str(tmp)
    if keep_home:
        env["HOME"] = base.get("HOME") or str(Path.home())
    else:
        home = Path(job_dir) / "home"
        home.mkdir(mode=0o700, parents=True, exist_ok=True)
        env["HOME"] = str(home)
    return env


# ------------------------------------------------------------------------------------ process tree


@dataclass(frozen=True)
class _Proc:
    pid: int
    ppid: int
    pgrp: int
    zombie: bool
    start: str | None  # start time from /proc, to notice a reused pid; None when unknown


def _proc_table(timeout: float | None = None) -> dict[int, _Proc]:
    """All processes. ``timeout`` limits the ``ps`` call where there is no ``/proc``."""
    if os.path.exists("/proc/self/stat"):
        return _proc_table_linux()
    return _proc_table_ps(timeout)


def _proc_table_linux() -> dict[int, _Proc]:
    table: dict[int, _Proc] = {}
    for entry in os.listdir("/proc"):
        if not entry.isdigit():
            continue
        try:
            with open(f"/proc/{entry}/stat", "rb") as f:
                raw = f.read().decode("ascii", "replace")
        except OSError:
            continue  # the process ended while we looked
        # The command name is in parentheses and may contain spaces and parentheses itself.
        fields = raw[raw.rfind(")") + 2 :].split()
        try:
            table[int(entry)] = _Proc(
                pid=int(entry),
                ppid=int(fields[1]),
                pgrp=int(fields[2]),
                zombie=fields[0] in ("Z", "X"),
                start=fields[19],
            )
        except (IndexError, ValueError):
            continue
    return table


def _proc_table_ps(  # pragma: no cover - platforms without /proc (macOS)
    timeout: float | None = None,
) -> dict[int, _Proc]:
    ps = shutil.which("ps")
    if ps is None:
        return {}
    out = subprocess.run(  # noqa: S603 - fixed argv, absolute path from which()
        [ps, "-A", "-o", "pid=,ppid=,pgid=,stat="],
        capture_output=True,
        text=True,
        check=False,
        timeout=timeout,
    ).stdout
    table: dict[int, _Proc] = {}
    for line in out.splitlines():
        parts = line.split()
        if len(parts) < 4 or not all(p.isdigit() for p in parts[:3]):
            continue
        pid, ppid, pgrp = (int(p) for p in parts[:3])
        table[pid] = _Proc(pid, ppid, pgrp, parts[3].startswith("Z"), None)
    return table


def _members(pgid: int, table: Mapping[int, _Proc]) -> dict[int, str | None]:
    """Live members of group ``pgid`` and all their live descendants, in any group or session."""
    children: dict[int, list[int]] = {}
    for p in table.values():
        children.setdefault(p.ppid, []).append(p.pid)
    # Only processes still in the group are seeds: a pid equal to ``pgid`` outside the group is a
    # reused pid, not our leader.
    seeds = [p.pid for p in table.values() if p.pgrp == pgid]
    found: dict[int, str | None] = {}
    seen: set[int] = set()
    stack = list(seeds)
    while stack:
        pid = stack.pop()
        if pid in seen:
            continue
        seen.add(pid)
        stack.extend(children.get(pid, ()))
        proc = table.get(pid)
        if proc is not None and not proc.zombie and pid > 1 and pid != os.getpid():
            found[pid] = proc.start
    return found


def _still_alive(
    pgid: int, targets: Mapping[int, str | None], table: Mapping[int, _Proc]
) -> dict[int, str | None]:
    alive: dict[int, str | None] = {}
    for pid, start in targets.items():
        proc = table.get(pid)
        if proc is not None and not proc.zombie and proc.start == start:
            alive[pid] = start
    for proc in table.values():
        if proc.pgrp == pgid and not proc.zombie:
            alive[proc.pid] = proc.start
    return alive


def _send(pgid: int, targets: Mapping[int, str | None], sig: signal.Signals) -> None:
    with contextlib.suppress(ProcessLookupError, PermissionError):
        os.killpg(pgid, sig)
    for pid in targets:
        with contextlib.suppress(ProcessLookupError, PermissionError):
            os.kill(pid, sig)


def _check_pgid(pgid: int) -> None:
    if pgid <= 1 or pgid == os.getpgrp():
        raise ValueError(f"refusing to signal process group {pgid}")


def kill_group(pgid: int, *, grace_s: float = TERM_GRACE_S) -> bool:
    """Stop process group ``pgid`` and every descendant of its members, including ones that left the
    group.

    Before any signal is sent, the process tree is walked from the group's members (on Linux through
    ``/proc/*/stat``, elsewhere through ``ps``) and every descendant is recorded. All of them get
    SIGTERM; after ``grace_s`` seconds whatever is left gets SIGKILL. Blocks until they are gone (or
    SIGKILL was sent and a short wait passed). A recorded pid is only signalled while its start time
    is unchanged, so a reused pid is left alone.

    Limit: a descendant whose parent had already exited before this call (reparented to init or a
    subreaper) and that left the group cannot be found this way. A cgroup or ``systemd-run --scope``
    backstop for that case belongs to a later story.

    Returns True if any process was signalled. Raises ValueError for pgid <= 1 or the caller's own
    group.
    """
    _check_pgid(pgid)
    targets = _members(pgid, _proc_table())
    if not targets:
        return False
    _send(pgid, targets, signal.SIGTERM)
    deadline = time.monotonic() + grace_s
    while True:
        table = _proc_table()
        # Children started during the grace period are added, so that they get SIGKILL below.
        targets = _still_alive(pgid, {**targets, **_members(pgid, table)}, table)
        if not targets:
            return True
        if time.monotonic() >= deadline:
            break
        time.sleep(_POLL_S)
    _send(pgid, targets, signal.SIGKILL)
    deadline = time.monotonic() + _KILL_WAIT_S
    while time.monotonic() < deadline:
        table = _proc_table()
        targets = _still_alive(pgid, targets, table)
        if not targets:
            break
        time.sleep(_POLL_S)
    return True


def descendants(root: int) -> dict[int, str | None]:
    """Live descendants of ``root`` (not ``root`` itself), in any group or session: pid → start."""
    table = _proc_table()
    children: dict[int, list[int]] = {}
    for p in table.values():
        children.setdefault(p.ppid, []).append(p.pid)
    found: dict[int, str | None] = {}
    stack = list(children.get(root, ()))
    while stack:
        pid = stack.pop()
        if pid in found or pid <= 1 or pid == os.getpid():
            continue
        proc = table[pid]
        stack.extend(children.get(pid, ()))
        if not proc.zombie:
            found[pid] = proc.start
    return found


def command_line(pid: int) -> str | None:
    """The command line of ``pid`` (arguments joined by spaces), or None where it cannot be read."""
    try:
        with open(f"/proc/{pid}/cmdline", "rb") as f:
            raw = f.read()
    except OSError:
        return None
    text = raw.rstrip(b"\0").replace(b"\0", b" ").decode("utf-8", "replace")
    return text or None


def kill_descendants(root: int, *, grace_s: float = TERM_GRACE_S) -> bool:
    """Stop every descendant of ``root`` (``root`` itself is left alone; it may be the caller).

    Like :func:`kill_group`: the tree is walked before any signal, all get SIGTERM, whatever is left
    after ``grace_s`` seconds gets SIGKILL. A process that was found once is followed by its start
    time, so it is still signalled after its parent died and it was reparented; a new descendant of
    ``root`` that appears during the grace period is added. Returns True if any was signalled.
    """
    targets = descendants(root)
    if not targets:
        return False
    for sig in (signal.SIGTERM, signal.SIGKILL):
        for pid in targets:
            with contextlib.suppress(ProcessLookupError, PermissionError):
                os.kill(pid, sig)
        deadline = time.monotonic() + (grace_s if sig == signal.SIGTERM else _KILL_WAIT_S)
        while True:
            table = _proc_table()
            known = {**targets, **descendants(root)} if sig == signal.SIGTERM else targets
            targets = {
                pid: start
                for pid, start in known.items()
                if (p := table.get(pid)) is not None and not p.zombie and p.start == start
            }
            if not targets or time.monotonic() >= deadline:
                break
            time.sleep(_POLL_S)
        if not targets:
            break
    return True


# ------------------------------------------------------------------------------------------ output


class _Tail:
    def __init__(self, limit: int) -> None:
        self._limit = limit
        self._parts: list[str] = []
        self._size = 0

    def add(self, text: str) -> None:
        if not text:
            return
        self._parts.append(text)
        self._size += len(text)
        if self._size > 2 * self._limit:
            joined = "".join(self._parts)[-self._limit :]
            self._parts, self._size = [joined], len(joined)

    def text(self) -> str:
        return "".join(self._parts)[-self._limit :]


class _Log:
    """One log file shared by both streams; writes whole lines so that the streams do not mix
    inside a line."""

    def __init__(self, path: Path) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND | os.O_CLOEXEC, 0o600)
        self._f = os.fdopen(fd, "w", encoding="utf-8", errors="replace")
        self._lock = threading.Lock()
        self._partial: dict[str, str] = {}
        self._closed = False

    def write(self, stream: str, text: str) -> None:
        with self._lock:
            if self._closed or not text:
                return
            buf = self._partial.get(stream, "") + text
            cut = buf.rfind("\n") + 1
            if cut == 0 and len(buf) > _LOG_LINE_MAX:
                cut = len(buf)
            if cut:
                self._f.write(buf[:cut])
            self._partial[stream] = buf[cut:]

    def end_stream(self, stream: str) -> None:
        with self._lock:
            rest = self._partial.pop(stream, "")
            if rest and not self._closed:
                self._f.write(rest + "\n")

    def note(self, text: str) -> None:
        with self._lock:
            if not self._closed:
                self._f.write(f"[torca] {text}\n")
                self._f.flush()

    def close(self) -> None:
        with self._lock:
            if not self._closed:
                for rest in self._partial.values():
                    if rest:
                        self._f.write(rest + "\n")
                self._closed = True
                self._f.close()


# ------------------------------------------------------------------------------------- ProcessHost


class ProcessHost:
    """Starts commands in their own session with timeout, redacted log and output tails (SPEC §5.2).

    ``redactor`` defaults to the process-wide one (:func:`torca.redact.get_redactor`), looked up at
    each run so that secrets resolved later are covered. ``term_grace_s`` is the wait between
    SIGTERM and SIGKILL. ``wrap`` rewrites every command before it starts, for example to run it
    inside the host's sandbox (:func:`torca.host.sandbox.wrap`); the log shows the wrapped command.
    """

    def __init__(
        self,
        *,
        redactor: Redactor | None = None,
        term_grace_s: float = TERM_GRACE_S,
        tail_chars: int = TAIL_CHARS,
        wrap: Callable[[list[str]], list[str]] | None = None,
    ) -> None:
        self._redactor = redactor
        self._wrap = wrap
        self.term_grace_s = term_grace_s
        self.tail_chars = tail_chars

    def run(
        self,
        cmd: Sequence[str],
        *,
        timeout_s: float | None,
        log_path: Path,
        env: Mapping[str, str],
        cwd: Path,
        on_start: Callable[[int], None] | None = None,
        stdin: bytes | None = None,
    ) -> ProcessResult:
        """Run ``cmd`` to completion and return its :class:`ProcessResult`.

        The command starts in a new session (its pid is the process group id) with exactly ``env``
        (build it with :func:`scrub_env`) in ``cwd``. ``stdin`` is written to its standard input,
        which is otherwise empty. stdout and stderr are redacted and appended, line by line, to
        ``log_path`` (created with mode 0600), after a ``$ command`` header line and before a
        ``[torca] exit …`` footer line.

        ``on_start(pgid)`` is called once the process runs, so that the caller can record the group
        (for example in the job's ``meta.json``) and stop it later with :func:`kill_group`. If it
        raises, the process is stopped and the exception propagates.

        After ``timeout_s`` seconds the group and its descendants are stopped (:func:`kill_group`)
        and the result has ``timed_out=True``. Processes left in the group after the command itself
        exits are stopped the same way, so a run never leaks processes it can find.
        """
        argv = [os.fspath(a) for a in cmd]
        if not argv:
            raise ValueError("empty command")
        if self._wrap is not None:
            argv = self._wrap(argv)
        redactor = self._redactor or get_redactor()
        log = _Log(Path(log_path))
        try:
            log.note(f"$ {redactor.redact(shlex.join(argv))}")
            try:
                proc = subprocess.Popen(  # noqa: S603 - running the given command is the purpose
                    argv,
                    cwd=cwd,
                    env=dict(env),
                    stdin=subprocess.PIPE if stdin is not None else subprocess.DEVNULL,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    start_new_session=True,
                )
            except OSError as e:
                log.note(f"could not start: {redactor.redact(str(e))}")
                raise
            return self._supervise(proc, timeout_s, log, redactor, on_start, stdin)
        finally:
            log.close()

    def _supervise(
        self,
        proc: subprocess.Popen[bytes],
        timeout_s: float | None,
        log: _Log,
        redactor: Redactor,
        on_start: Callable[[int], None] | None,
        stdin: bytes | None,
    ) -> ProcessResult:
        pgid = proc.pid
        if proc.stdout is None or proc.stderr is None:  # pragma: no cover - both are PIPE above
            raise RuntimeError("output pipes missing")
        tails = {"stdout": _Tail(self.tail_chars), "stderr": _Tail(self.tail_chars)}
        readers = [
            threading.Thread(
                target=_pump,
                args=(stream, name, log, tails[name], redactor),
                name=f"torca-{name}-{pgid}",
                daemon=True,
            )
            for name, stream in (("stdout", proc.stdout), ("stderr", proc.stderr))
        ]
        for t in readers:
            t.start()
        if stdin is not None:
            threading.Thread(
                target=_feed_stdin,
                args=(proc.stdin, stdin),
                name=f"torca-stdin-{pgid}",
                daemon=True,
            ).start()

        timed_out = False
        try:
            if on_start is not None:
                on_start(pgid)
            try:
                rc = proc.wait(timeout=timeout_s)
            except subprocess.TimeoutExpired:
                timed_out = True
                log.note(
                    f"timeout after {timeout_s:g} s: SIGTERM to group {pgid} and its descendants, "
                    f"SIGKILL after {self.term_grace_s:g} s"
                )
                kill_group(pgid, grace_s=self.term_grace_s)
                rc = proc.wait()
        except BaseException:
            kill_group(pgid, grace_s=self.term_grace_s)
            proc.wait()
            raise
        finally:
            if not timed_out and _members(pgid, _proc_table()):
                log.note(f"stopping processes left in group {pgid} after the command ended")
                kill_group(pgid, grace_s=self.term_grace_s)
            deadline = time.monotonic() + _DRAIN_S
            for t in readers:
                t.join(timeout=max(0.0, deadline - time.monotonic()))
            if any(t.is_alive() for t in readers):
                log.note("output still held open by a process outside the group; stopped reading")

        exit_code, sig = (rc, None) if rc >= 0 else (None, -rc)
        log.note(
            f"exit code={exit_code} signal={_signal_name(sig)} timed_out={str(timed_out).lower()}"
        )
        return ProcessResult(
            exit_code=exit_code,
            signal=sig,
            timed_out=timed_out,
            stdout_tail=tails["stdout"].text(),
            stderr_tail=tails["stderr"].text(),
            pgid=pgid,
        )


def _signal_name(sig: int | None) -> str:
    if sig is None:
        return "none"
    try:
        return signal.Signals(sig).name
    except ValueError:
        return str(sig)


def _pump(stream: IO[bytes], name: str, log: _Log, tail: _Tail, redactor: Redactor) -> None:
    decoder = codecs.getincrementaldecoder("utf-8")(errors="replace")
    redacting = StreamRedactor(redactor)
    fd = stream.fileno()
    try:
        while True:
            try:
                data = os.read(fd, _READ_SIZE)
            except OSError:
                break
            if not data:
                break
            text = redacting.feed(decoder.decode(data))
            tail.add(text)
            log.write(name, text)
        text = redacting.feed(decoder.decode(b"", final=True)) + redacting.flush()
        tail.add(text)
        log.write(name, text)
        log.end_stream(name)
    finally:
        stream.close()


def _feed_stdin(pipe: IO[bytes] | None, data: bytes) -> None:
    if pipe is None:
        return
    with contextlib.suppress(BrokenPipeError, OSError):
        pipe.write(data)
    with contextlib.suppress(BrokenPipeError, OSError):
        pipe.close()
