"""The flow that ``spike/sdk/in_flow.py`` deploys: start the SDK child from inside a flow run.

It lives in a folder of its own because the process worker starts the flow-run process with this
folder as its working directory (first on ``sys.path``), and ``spike/sdk/concurrent.py`` would
shadow the stdlib ``concurrent`` package there.
"""

from __future__ import annotations

import json
import os
import pwd
import subprocess
import tempfile
import time
from pathlib import Path
from typing import Any

from prefect import flow


def fd_ok(fd: int) -> bool:
    try:
        os.fstat(fd)
    except OSError:
        return False
    return True


def has_ctty() -> bool:
    try:
        fd = os.open("/dev/tty", os.O_RDONLY)
    except OSError:
        return False
    os.close(fd)
    return True


@flow(name="torca-sdk-spike-child")
def sdk_child_flow(sdk_python: str, run_case: str, out_dir: str, case: str = "success") -> dict:
    """Start ``run_case.py`` from the flow-run process and report what that process saw."""
    env = {k: v for k, v in os.environ.items() if not k.startswith("PREFECT_")}
    user = pwd.getpwuid(os.getuid()).pw_name
    seen: dict[str, Any] = {
        "flow_pid": os.getpid(),
        "flow_pgid": os.getpgid(0),
        "flow_sid": os.getsid(0),
        "stdin_isatty": os.isatty(0) if fd_ok(0) else None,
        "stdout_isatty": os.isatty(1) if fd_ok(1) else None,
        "ctty": has_ctty(),
        "HOME_is_set": "HOME" in os.environ,
        "HOME_matches_pw": os.environ.get("HOME") == os.path.expanduser("~" + user),
        "prefect_vars_in_flow_env": sorted(k for k in os.environ if k.startswith("PREFECT_")),
        "ANTHROPIC_API_KEY_set": "ANTHROPIC_API_KEY" in os.environ,
        "in_tmux": "TMUX" in os.environ,
        "invocation_id_set": "INVOCATION_ID" in os.environ,
    }
    t0 = time.monotonic()
    res = subprocess.run(
        [sdk_python, run_case, "--case", case, "--tag", "inflow", "--out", out_dir],
        capture_output=True,
        text=True,
        env=env,
        timeout=600,
        check=False,
        cwd=tempfile.mkdtemp(prefix="torca-spike-inflow-cwd-"),
    )
    seen["child_exit"] = res.returncode
    seen["child_seconds"] = round(time.monotonic() - t0, 2)
    seen["child_stdout"] = res.stdout.strip()[-1500:]
    seen["child_stderr"] = res.stderr.strip()[-1500:]
    Path(out_dir, f"flow-seen-{os.getpid()}.json").write_text(json.dumps(seen, indent=2))
    return seen
