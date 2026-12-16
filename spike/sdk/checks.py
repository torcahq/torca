"""Helper checks for the Agent SDK spike that need more than one ``run_case.py`` call.

Run with the spike venv from the repository root, for example:

    spike/sdk/.venv/bin/python spike/sdk/checks.py kill --case long_sleep --out spike/sdk/out/w2

Sub-commands:

* ``kill``: start ``run_case.py`` in a new process group, wait until the agent's Bash tool runs
  ``sleep 120``, record the process tree (pid, pgid, sid, command) and the environment variable
  *names* of the bundled binary, kill the process group with SIGTERM, then report survivors and
  (for ``docker_then_sleep``) whether the container the agent started is still running.
* ``home``: list files under ``$HOME`` that changed during one ``run_case.py`` call.
* ``fake_home``: run a case with ``HOME`` set to a temporary directory holding no login, or a
  credential file with FAKE expired tokens, and report how it surfaces.
* ``auth_status``: run the bundled binary's ``auth status`` (no model call) and report the
  exit code and the JSON key names only.

Every output is written under ``--out`` (git-ignored); nothing prints a credential.
"""

# ruff: noqa: E402

from __future__ import annotations

import sys
from pathlib import Path

# This folder holds `concurrent.py` (the name the story asks for), which shadows the stdlib package
# `concurrent` (needed by asyncio) while the folder is on sys.path. Drop it before other imports.
_HERE = Path(__file__).resolve().parent
sys.path[:] = [p for p in sys.path if Path(p or ".").resolve() != _HERE]

import argparse
import contextlib
import json
import os
import signal
import subprocess
import tempfile
import time
from typing import Any

HERE = Path(__file__).resolve().parent
PY = sys.executable
BUNDLED = Path(__import__("claude_agent_sdk").__file__).parent / "_bundled" / "claude"


def proc_table() -> dict[int, dict[str, Any]]:
    table = {}
    for d in Path("/proc").iterdir():
        if not d.name.isdigit():
            continue
        try:
            stat = (d / "stat").read_text()
            cmd = (d / "cmdline").read_bytes().replace(b"\0", b" ").decode(errors="replace")
        except OSError:
            continue
        rest = stat.rsplit(")", 1)[1].split()
        table[int(d.name)] = {
            "ppid": int(rest[1]),
            "pgid": int(rest[2]),
            "sid": int(rest[3]),
            "cmd": cmd.strip()[:160],
        }
    return table


def descendants(root: int, table: dict[int, dict[str, Any]]) -> list[int]:
    out, todo = [], [root]
    while todo:
        p = todo.pop()
        kids = [c for c, info in table.items() if info["ppid"] == p]
        out.extend(kids)
        todo.extend(kids)
    return out


def env_names(pid: int) -> list[str]:
    try:
        raw = Path(f"/proc/{pid}/environ").read_bytes()
    except OSError:
        return []
    return sorted(kv.split(b"=", 1)[0].decode() for kv in raw.split(b"\0") if kv)


def env_value(pid: int, name: str) -> str | None:
    try:
        raw = Path(f"/proc/{pid}/environ").read_bytes()
    except OSError:
        return None
    for kv in raw.split(b"\0"):
        k, _, v = kv.partition(b"=")
        if k.decode() == name:
            return v.decode()
    return None


def cmd_kill(args: argparse.Namespace) -> dict[str, Any]:
    env = dict(os.environ)
    env["TORCA_SPIKE_PARENT"] = "parent-FAKE-value"
    cwd = args.cwd or tempfile.mkdtemp(prefix="torca-spike-kill-")
    child = subprocess.Popen(
        [
            PY,
            str(HERE / "run_case.py"),
            "--case",
            args.case,
            "--out",
            args.out,
            "--cwd",
            cwd,
            "--env",
            "TORCA_SPIKE_OPT=opt-FAKE-value",
        ],
        env=env,
        start_new_session=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
    )
    pgid = os.getpgid(child.pid)
    deadline = time.monotonic() + args.wait
    tree: dict[int, dict[str, Any]] = {}
    while time.monotonic() < deadline:
        table = proc_table()
        pids = descendants(child.pid, table)
        tree = {p: table[p] for p in pids}
        if any(
            info["cmd"].startswith("sleep 120") or " sleep 120" in info["cmd"]
            for info in tree.values()
        ):
            break
        time.sleep(0.5)
    else:
        child.kill()
        return {"error": "sleep 120 never appeared", "tree": tree}
    time.sleep(1)
    table = proc_table()
    tree = {p: table[p] for p in descendants(child.pid, table)}
    binary = [p for p, i in tree.items() if "claude" in i["cmd"].split(" ")[0]]
    report: dict[str, Any] = {
        "case": args.case,
        "child": {"pid": child.pid, "pgid": pgid},
        "tree": {str(p): {k: v for k, v in i.items()} for p, i in tree.items()},
        "binary_pids": binary,
    }
    if binary:
        b = binary[0]
        names = env_names(b)
        report["binary_env"] = {
            "names": names,
            "TORCA_SPIKE_PARENT": env_value(b, "TORCA_SPIKE_PARENT"),
            "TORCA_SPIKE_OPT": env_value(b, "TORCA_SPIKE_OPT"),
            "HOME_is_real_home": env_value(b, "HOME") == str(Path.home()),
            "CLAUDECODE_present": "CLAUDECODE" in names,
        }
    sleepers = [p for p, i in tree.items() if "sleep 120" in i["cmd"]]
    if sleepers:
        report["bash_tool_env_has_parent_var"] = (
            env_value(sleepers[-1], "TORCA_SPIKE_PARENT") is not None
        )
    report["pgids_in_tree"] = sorted({i["pgid"] for i in tree.values()})
    report["signal"] = args.signal
    os.killpg(pgid, getattr(signal, args.signal))
    t_kill = time.monotonic()
    try:
        child.wait(timeout=15)
    except subprocess.TimeoutExpired:
        report["child_survived_15s"] = True
    time.sleep(3)
    alive = {p for p in tree if Path(f"/proc/{p}").exists()}
    table = proc_table()
    report["survivors"] = {str(p): table[p] for p in alive if p in table}
    report["child_exit"] = child.returncode
    report["seconds_to_exit"] = round(time.monotonic() - t_kill, 2)
    if args.case == "docker_then_sleep":
        ps = subprocess.run(
            [
                "docker",
                "ps",
                "-a",
                "--filter",
                "name=torca-spike-f55",
                "--format",
                "{{.Names}} {{.Status}}",
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        report["container_after_kill"] = ps.stdout.strip()
    # Clean up survivors we started.
    for p in alive:
        with contextlib.suppress(ProcessLookupError):
            os.kill(p, signal.SIGKILL)
    out = child.stdout.read().decode() if child.stdout else ""
    report["run_case_stdout"] = out[-1500:]
    return report


def snapshot(root: Path, skip: list[Path]) -> dict[str, float]:
    snap = {}
    for dirpath, dirnames, filenames in os.walk(root):
        dp = Path(dirpath)
        if any(dp == s or s in dp.parents for s in skip):
            dirnames[:] = []
            continue
        for f in filenames:
            p = dp / f
            with contextlib.suppress(OSError):
                snap[str(p)] = p.stat().st_mtime
    return snap


def cmd_home(args: argparse.Namespace) -> dict[str, Any]:
    home = Path.home()
    skip = [home / s for s in args.skip]
    cwd = args.cwd or tempfile.mkdtemp(prefix="torca-spike-home-")
    before = snapshot(home, skip)
    t0 = time.time()
    res = subprocess.run(
        [PY, str(HERE / "run_case.py"), "--case", args.case, "--out", args.out, "--cwd", cwd],
        capture_output=True,
        text=True,
        check=False,
    )
    after = snapshot(home, skip)

    def rel(p: str) -> str:
        return "~/" + str(Path(p).relative_to(home))

    created = sorted(rel(p) for p in after if p not in before)
    changed = sorted(
        rel(p) for p in after if p in before and after[p] != before[p] and after[p] >= t0
    )
    return {
        "case": args.case,
        "cwd_slug_hint": cwd.replace("/", "-"),
        "created": created,
        "changed": changed,
        "skipped_dirs": args.skip,
        "run_case": res.stdout.strip()[-800:],
    }


def cmd_fake_home(args: argparse.Namespace) -> dict[str, Any]:
    fake_home = Path(tempfile.mkdtemp(prefix="torca-spike-fakehome-"))
    if args.variant == "expired":
        (fake_home / ".claude").mkdir()
        cred = {
            "claudeAiOauth": {
                "accessToken": "sk-ant-oat01-FAKE-expired-access-token",
                "refreshToken": "sk-ant-ort01-FAKE-revoked-refresh-token",
                "expiresAt": int((time.time() - 3600) * 1000),
                "scopes": ["user:inference", "user:profile"],
                "subscriptionType": "max",
            }
        }
        f = fake_home / ".claude" / ".credentials.json"
        f.write_text(json.dumps(cred))
        f.chmod(0o600)
    env = dict(os.environ)
    env["HOME"] = str(fake_home)
    cwd = tempfile.mkdtemp(prefix="torca-spike-fh-cwd-")
    res = subprocess.run(
        [
            PY,
            str(HERE / "run_case.py"),
            "--case",
            "success",
            "--tag",
            f"home_{args.variant}",
            "--out",
            args.out,
            "--cwd",
            cwd,
        ],
        capture_output=True,
        text=True,
        env=env,
        check=False,
        timeout=180,
    )
    status = subprocess.run(
        [str(BUNDLED), "auth", "status", "--json"],
        capture_output=True,
        text=True,
        env={k: v for k, v in env.items() if not k.startswith(("CLAUDECODE", "CLAUDE_CODE_"))},
        check=False,
        timeout=60,
    )
    return {
        "variant": args.variant,
        "run_case": res.stdout.strip()[-1500:],
        "run_case_stderr": res.stderr.strip()[-800:],
        "auth_status_exit": status.returncode,
        "auth_status_stdout": status.stdout.strip()[-800:],
        "auth_status_stderr": status.stderr.strip()[-400:],
    }


def key_shape(value: Any) -> Any:
    if isinstance(value, dict):
        return {k: key_shape(v) for k, v in value.items()}
    return type(value).__name__


def cmd_auth_status(args: argparse.Namespace) -> dict[str, Any]:
    env = {k: v for k, v in os.environ.items() if not k.startswith(("CLAUDECODE", "CLAUDE_CODE_"))}
    env.pop("ANTHROPIC_API_KEY", None)
    t0 = time.monotonic()
    status = subprocess.run(
        [str(BUNDLED), "auth", "status", "--json"],
        capture_output=True,
        text=True,
        env=env,
        check=False,
        timeout=60,
    )
    out: dict[str, Any] = {
        "exit": status.returncode,
        "seconds": round(time.monotonic() - t0, 2),
        "stderr_tail": status.stderr.strip()[-300:],
    }
    try:
        out["json_shape"] = key_shape(json.loads(status.stdout))
        parsed = json.loads(status.stdout)
        out["loggedIn"] = parsed.get("loggedIn")
        out["authMethod"] = parsed.get("authMethod")
    except json.JSONDecodeError:
        out["stdout_not_json"] = True
    cred = Path.home() / ".claude" / ".credentials.json"
    if cred.exists():
        data = json.loads(cred.read_text())
        out["credential_file_shape"] = key_shape(data)
        oauth = data.get("claudeAiOauth", {})
        if "expiresAt" in oauth:
            out["access_token_expires_in_s"] = round(oauth["expiresAt"] / 1000 - time.time())
    return out


def main() -> int:
    p = argparse.ArgumentParser()
    sub = p.add_subparsers(dest="cmd", required=True)
    k = sub.add_parser("kill")
    k.add_argument("--case", default="long_sleep")
    k.add_argument("--out", required=True)
    k.add_argument("--cwd")
    k.add_argument("--wait", type=float, default=90)
    k.add_argument("--signal", default="SIGTERM", choices=["SIGTERM", "SIGKILL", "SIGINT"])
    h = sub.add_parser("home")
    h.add_argument("--case", default="success")
    h.add_argument("--out", required=True)
    h.add_argument("--cwd")
    h.add_argument("--skip", nargs="*", default=[".cache/uv", ".local/share/uv", ".cache/pip"])
    f = sub.add_parser("fake_home")
    f.add_argument("--variant", choices=["empty", "expired"], required=True)
    f.add_argument("--out", required=True)
    a = sub.add_parser("auth_status")
    a.add_argument("--out", required=True)
    args = p.parse_args()
    report = {
        "kill": cmd_kill,
        "home": cmd_home,
        "fake_home": cmd_fake_home,
        "auth_status": cmd_auth_status,
    }[args.cmd](args)
    Path(args.out).mkdir(parents=True, exist_ok=True)
    label = getattr(args, "case", getattr(args, "variant", ""))
    name = f"check-{args.cmd}-{label}-{getattr(args, 'signal', '')}-{time.strftime('%H%M%S')}.json"
    (Path(args.out) / name).write_text(json.dumps(report, indent=2, default=repr))
    print(json.dumps(report, indent=2, default=repr))
    return 0


if __name__ == "__main__":
    sys.exit(main())
