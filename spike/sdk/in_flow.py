"""Check F5-1: start ``run_case.py`` as a child from inside a Prefect flow run on a process worker.

Run with the repository's own environment (Prefect 3.9.8), not the SDK venv:

    .venv/bin/python spike/sdk/in_flow.py --out spike/sdk/out/w2/inflow

What it does, all on 127.0.0.1 and all torn down at the end:

1. picks a free port (bind to port 0), makes a temporary ``PREFECT_HOME`` with SQLite, and starts
   ``prefect server start`` in its own process group;
2. creates a ``process`` work pool, deploys ``sdk_child_flow`` from this file (``from_source``
   with a local directory, no pull steps) and starts ``prefect worker start`` in its own process
   group;
3. submits one flow run and waits for a final state. Inside the flow-run process, the flow
   (``spike/sdk/flow/sdk_child_flow.py``: a folder of its own, because the flow-run process puts
   its working directory first on ``sys.path`` and ``spike/sdk/concurrent.py`` would shadow the
   stdlib ``concurrent`` package there) starts
   ``spike/sdk/.venv/bin/python spike/sdk/run_case.py --case success`` with the flow-run
   process's own environment minus ``PREFECT_*`` (``run_case.py`` drops those too), records what
   it saw (TTY, HOME, process ids) and returns the child's JSON line;
4. kills the worker and server process groups (SIGTERM, then SIGKILL) and removes the temp home.

The report is written to ``<out>/inflow-<stamp>.json``.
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
import json
import os
import shutil
import signal
import socket
import subprocess
import tempfile
import time
import urllib.request
from typing import Any

HERE = Path(__file__).resolve().parent
REPO = HERE.parent.parent
SDK_PY = HERE / ".venv" / "bin" / "python"
PREFECT = Path(sys.executable).parent / "prefect"


def _fd_ok(fd: int) -> bool:
    try:
        os.fstat(fd)
    except OSError:
        return False
    return True


def _has_ctty() -> bool:
    try:
        fd = os.open("/dev/tty", os.O_RDONLY)
    except OSError:
        return False
    os.close(fd)
    return True


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def kill_group(proc: subprocess.Popen[bytes], name: str, report: dict[str, Any]) -> None:
    try:
        pgid = os.getpgid(proc.pid)
    except ProcessLookupError:
        report[f"{name}_already_gone"] = True
        return
    os.killpg(pgid, signal.SIGTERM)
    try:
        proc.wait(timeout=20)
    except subprocess.TimeoutExpired:
        os.killpg(pgid, signal.SIGKILL)
        proc.wait(timeout=10)
        report[f"{name}_needed_sigkill"] = True


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True)
    ap.add_argument("--case", default="success")
    ap.add_argument("--label", default="", help="free text stored in the report, e.g. Worker 2")
    args = ap.parse_args()
    out = Path(args.out).resolve()
    out.mkdir(parents=True, exist_ok=True)

    port = free_port()
    if port in (4200, 4210, 4300):  # never the ports other servers use
        port = free_port()
    home = Path(tempfile.mkdtemp(prefix="torca-sdk-spike-prefect-"))
    api = f"http://127.0.0.1:{port}/api"
    base_env = {k: v for k, v in os.environ.items() if not k.startswith("PREFECT_")}
    env = {
        **base_env,
        "PREFECT_HOME": str(home),
        "PREFECT_API_URL": api,
        "PREFECT_SERVER_API_HOST": "127.0.0.1",
        "PREFECT_SERVER_API_PORT": str(port),
        "PREFECT_API_DATABASE_CONNECTION_URL": f"sqlite+aiosqlite:///{home}/prefect.db",
        "PREFECT_SERVER_ANALYTICS_ENABLED": "false",
        "PREFECT_UI_ENABLED": "false",
        "PREFECT_LOGGING_LEVEL": "WARNING",
    }
    report: dict[str, Any] = {
        "label": args.label,
        "port": port,
        "outer_stdin_isatty": os.isatty(0) if _fd_ok(0) else None,
        "outer_ctty": _has_ctty(),
        "outer_in_tmux": "TMUX" in os.environ,
        "outer_invocation_id_set": "INVOCATION_ID" in os.environ,
    }
    logs = out / f"prefect-{time.strftime('%H%M%S')}"
    logs.mkdir()
    server = subprocess.Popen(
        [str(PREFECT), "server", "start", "--host", "127.0.0.1", "--port", str(port)],
        env=env,
        stdin=subprocess.DEVNULL,
        stdout=(logs / "server.log").open("wb"),
        stderr=subprocess.STDOUT,
        start_new_session=True,
    )
    worker: subprocess.Popen[bytes] | None = None
    try:
        t0 = time.monotonic()
        while time.monotonic() - t0 < 120:
            try:
                with urllib.request.urlopen(f"{api}/health", timeout=2) as r:
                    if r.status == 200:
                        break
            except OSError:
                time.sleep(0.5)
        else:
            raise RuntimeError("server did not become healthy")
        report["server_ready_s"] = round(time.monotonic() - t0, 2)
        subprocess.run(
            [str(PREFECT), "work-pool", "create", "torca-sdk-spike", "--type", "process"],
            env=env,
            check=True,
            capture_output=True,
        )
        deploy_code = (
            "from prefect import flow\n"
            f"f = flow.from_source(source={str(HERE / 'flow')!r},"
            " entrypoint='sdk_child_flow.py:sdk_child_flow')\n"
            "print(f.deploy(name='spike', work_pool_name='torca-sdk-spike', build=False,"
            " push=False, print_next_steps=False))\n"
        )
        dep = subprocess.run(
            [sys.executable, "-c", deploy_code],
            env=env,
            check=False,
            capture_output=True,
            text=True,
        )
        report["deploy_exit"] = dep.returncode
        if dep.returncode != 0:
            report["deploy_stderr"] = dep.stderr[-2000:]
            raise RuntimeError("deploy failed")

        worker = subprocess.Popen(
            [
                str(PREFECT),
                "worker",
                "start",
                "--pool",
                "torca-sdk-spike",
                "--type",
                "process",
                "--name",
                "torca-sdk-spike-worker",
                "--limit",
                "1",
            ],
            env=env,
            stdin=subprocess.DEVNULL,
            stdout=(logs / "worker.log").open("wb"),
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
        # Submit from a fresh process, so that the Prefect client reads this server's settings.
        submit_code = (
            "import json\n"
            "from prefect.deployments import run_deployment\n"
            "fr = run_deployment('torca-sdk-spike-child/spike', parameters={!r}, timeout=900)\n"
            "print(json.dumps({{'state': fr.state.type.value if fr.state else None}}))\n"
        ).format(
            {
                "sdk_python": str(SDK_PY),
                "run_case": str(HERE / "run_case.py"),
                "out_dir": str(out),
                "case": args.case,
            },
        )
        t1 = time.monotonic()
        t1_wall = time.time()
        sub = subprocess.run(
            [sys.executable, "-c", submit_code],
            env=env,
            check=False,
            capture_output=True,
            text=True,
            timeout=1000,
        )
        report["flow_run_seconds"] = round(time.monotonic() - t1, 2)
        try:
            report["flow_state"] = json.loads(sub.stdout.strip().splitlines()[-1])["state"]
        except (IndexError, ValueError, KeyError):
            report["submit_stderr"] = sub.stderr[-2000:]
        seen = sorted(out.glob("flow-seen-*.json"), key=lambda p: p.stat().st_mtime)
        if seen and seen[-1].stat().st_mtime >= t1_wall - 1:
            report["flow_result"] = json.loads(seen[-1].read_text())
    except Exception as exc:
        report["error"] = f"{type(exc).__name__}: {exc}"
    finally:
        if worker is not None:
            kill_group(worker, "worker", report)
        kill_group(server, "server", report)
        shutil.rmtree(home, ignore_errors=True)
    dest = out / f"inflow-{time.strftime('%Y%m%dT%H%M%S')}.json"
    dest.write_text(json.dumps(report, indent=2, default=repr))
    print(json.dumps(report, indent=2, default=repr))
    return 0 if report.get("flow_state") == "COMPLETED" else 1


if __name__ == "__main__":
    sys.exit(main())
