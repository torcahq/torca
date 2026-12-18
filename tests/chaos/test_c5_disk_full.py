"""Chaos C5 (SPEC §12.2, §9.1 disk row): the scratch disk fills up during a job.

Both workers keep their scratch on one small file system of :data:`DISK_MIB` MiB (a tmpfs, else a
loopback ext4 image; the test is skipped if it can mount neither). The ticket's first run is the
fake runner's ``hang``; while its agent runs, the test plays a runaway agent and writes a file into
the workspace until less than ``min_free_disk_gb`` is left. Then:

1. the size watch (``max_workspace_gb``) stops the agent and the job ends ``infra_failure``;
2. the ``disk_free`` guard fails and the host report says the host is not accepting;
3. the janitor's eviction (clean-up stage 5) deletes the finished job folder, archiving it first;
4. the host accepts again and the retry (its body is now ``success``) ends ``in_review``.

Mounting needs root: ``sudo -n`` (GitHub's hosted runners allow it) or a test run that is root
already, for example inside ``unshare -rm`` on a machine without sudo.
"""

from __future__ import annotations

import contextlib
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tarfile
import time
import tomllib
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
import tomli_w

from tests.chaos.conftest import ChaosStack
from tests.integration.torca_e2e_stack import WORKERS
from torca import prefect_io
from torca.model import job_key
from torca.testing.prefect_harness import PrefectServer, scaled

pytestmark = [
    pytest.mark.chaos,
    pytest.mark.skipif(sys.platform != "linux", reason="mounts a small file system, Linux only"),
    pytest.mark.timeout(600),
]

MIB = 1024**2
GIB = 1024**3
DISK_MIB = 64
"""Size of the scratch file system shared by both workers."""
MIN_FREE_MIB = 24
"""``[guards] min_free_disk_gb`` of both workers, in MiB."""
MAX_WORKSPACE_MIB = 16
"""``[guards] max_workspace_gb`` of both workers, in MiB."""
LEFT_FREE_MIB = 8
"""What the runaway agent leaves free on scratch (well under :data:`MIN_FREE_MIB`)."""
WATCH_S = 300.0
"""Longest wait for the whole story: size watch (every 30 s), two host checks (every 30 s each),
the retry backoff and the second run."""


# ---------------------------------------------------------------------------------- the disk


def _root_prefix() -> list[str] | None:
    """How to run a command as root: directly, through ``sudo -n``, or not at all (``None``)."""
    if os.geteuid() == 0:
        return []
    sudo = shutil.which("sudo")
    if sudo is None:
        return None
    done = subprocess.run(  # noqa: S603 - fixed program
        [sudo, "-n", "true"], capture_output=True, check=False
    )
    return [sudo, "-n"] if done.returncode == 0 else None


def _run(argv: list[str]) -> str:
    """Run ``argv``; return its error text, empty on success."""
    done = subprocess.run(argv, capture_output=True, text=True, check=False)  # noqa: S603
    return "" if done.returncode == 0 else f"{' '.join(argv)}: {done.stderr.strip()}"


def _mount_small_fs(point: Path, image: Path) -> tuple[list[str], list[str]]:
    """Mount a :data:`DISK_MIB` MiB file system at ``point``, writable by this user.

    Returns the unmount command and the reasons of the ways that failed; the unmount command is
    empty if nothing could be mounted.
    """
    root = _root_prefix()
    if root is None:
        return [], ["neither root nor passwordless sudo, so nothing can be mounted"]
    reasons: list[str] = []
    umount = [*root, "umount", "--lazy", str(point)]
    error = _run(
        [
            *root,
            "mount",
            "-t",
            "tmpfs",
            "-o",
            f"size={DISK_MIB}m,mode=0700,uid={os.getuid()},gid={os.getgid()}",
            "tmpfs",
            str(point),
        ]
    )
    if not error:
        return umount, reasons
    reasons.append(error)
    mkfs = shutil.which("mkfs.ext4") or shutil.which("mkfs.ext4", path="/usr/sbin:/sbin")
    if mkfs is None:
        return [], [*reasons, "no mkfs.ext4 for a loopback image"]
    with image.open("wb") as fh:
        fh.truncate(DISK_MIB * MIB)
    # `-m 0`: no blocks kept for root, so the free space the guards see is what a job can use.
    error = _run([mkfs, "-q", "-F", "-m", "0", str(image)]) or _run(
        [*root, "mount", "-o", "loop", str(image), str(point)]
    )
    if error:
        return [], [*reasons, error]
    error = _run([*root, "chown", f"{os.getuid()}:{os.getgid()}", str(point)])
    if error:
        _run(umount)
        return [], [*reasons, error]
    return umount, reasons


@pytest.fixture
def small_disk(tmp_path: Path) -> Iterator[Path]:
    """A small file system of its own, mounted for this test alone."""
    point = tmp_path / "small-disk"
    point.mkdir()
    umount, reasons = _mount_small_fs(point, tmp_path / "small-disk.img")
    if not umount:
        pytest.skip("C5 needs a small scratch file system: " + "; ".join(reasons))
    try:
        yield point
    finally:
        _run(umount)


# --------------------------------------------------------------------------------- the stack


class DiskStack(ChaosStack):
    """:class:`ChaosStack` whose workers keep scratch on ``disk`` and watch its space closely."""

    def __init__(self, server: PrefectServer, root: Path, disk: Path) -> None:
        super().__init__(server, root)
        self.disk = disk

    def write_host(self, name: str) -> Path:
        path = super().write_host(name)
        data: dict[str, Any] = tomllib.loads(path.read_text(encoding="utf-8"))
        data["scratch"] = str(self.disk / name)
        data["guards"]["min_free_disk_gb"] = MIN_FREE_MIB / 1024
        data["guards"]["max_workspace_gb"] = MAX_WORKSPACE_MIB / 1024
        data["guards"]["busy_above_pct"] = "off"
        path.write_text(tomli_w.dumps(data), encoding="utf-8")
        return path

    def scratch(self, name: str) -> Path:
        return self.disk / name


@pytest.fixture
def disk_stack(
    small_disk: Path, prefect_server: PrefectServer, prefect_api_env: None, tmp_path: Path
) -> Iterator[DiskStack]:
    """A :class:`DiskStack`, not started. It stops before ``small_disk`` is unmounted."""
    stack = DiskStack(prefect_server, tmp_path, small_disk)
    prefect_io.configure(
        prefect_server.api_url, tmp_path / "prefect-client", state_dir=tmp_path / "client-state"
    )
    try:
        yield stack
    finally:
        stack.stop()
        prefect_io.reset()


# ----------------------------------------------------------------------------------- helpers


def _free(path: Path) -> int:
    return shutil.disk_usage(path).free


def _running_job(stack: DiskStack) -> tuple[str, Path] | None:
    """The worker and folder of the job whose agent runs now, if any."""
    for name in WORKERS:
        for meta in stack.scratch(name).glob("jobs/*/meta.json"):
            with contextlib.suppress(OSError, ValueError):
                data = json.loads(meta.read_text(encoding="utf-8") or "{}")
                if data.get("pgid") and not data.get("outcome") and (meta.parent / "repo").is_dir():
                    return name, meta.parent
    return None


def _fill(folder: Path, disk: Path) -> int:
    """Write ``folder/runaway.bin`` until :data:`LEFT_FREE_MIB` is left on ``disk``; its size."""
    size = 0
    chunk = b"\0" * MIB
    with (folder / "runaway.bin").open("wb") as fh:
        while _free(disk) - len(chunk) >= LEFT_FREE_MIB * MIB:
            fh.write(chunk)
            fh.flush()
            os.fsync(fh.fileno())
            size += len(chunk)
    return size


def _releases(stack: DiskStack, ticket: int) -> list[tuple[str, dict[str, Any]]]:
    """Body and data of the ticket's ``release`` events, in order."""
    db = stack.root / "bridge" / "data" / "torca.db"
    with contextlib.closing(sqlite3.connect(f"file:{db}?mode=ro", uri=True)) as conn:
        rows = conn.execute(
            "SELECT body, data_json FROM ticket_events WHERE ticket_id = ? AND kind = 'release'"
            " ORDER BY id",
            (ticket,),
        ).fetchall()
    return [(str(r[0] or ""), json.loads(r[1] or "{}")) for r in rows]


def _archived_meta(stack: DiskStack, host: str, folder: str) -> dict[str, Any]:
    """``meta.json`` of the job folder ``folder`` from the janitor's archive on ``host``."""
    found = sorted((stack.root / host).rglob(f"archive/**/{folder}*.tar.gz"))
    assert found, f"no archive of {folder} under {stack.root / host}"
    with tarfile.open(found[0], "r:gz") as tar:
        member = tar.extractfile(f"{folder}/meta.json")
        assert member is not None
        data: dict[str, Any] = json.loads(member.read())
    return data


# -------------------------------------------------------------------------------------- test


def test_c5_infra_failure_host_stops_then_recovers(disk_stack: DiskStack) -> None:
    stack = disk_stack
    stack.start()
    ticket = stack.add("fills the scratch disk", script="hang(110)")

    found: tuple[str, Path] | None = None
    deadline = time.monotonic() + scaled(WATCH_S)
    while found is None:
        assert time.monotonic() < deadline, stack.diagnose([ticket])
        found = _running_job(stack)
        time.sleep(0.5)
    host, folder = found
    # The prompt of r1 is fixed now; the retry should succeed.
    stack.set_body(ticket, "torca-fake: success\n")
    written = _fill(folder / "repo", stack.disk)
    assert written > MAX_WORKSPACE_MIB * MIB, written
    assert _free(stack.disk) < MIN_FREE_MIB * MIB

    # Watch the host reports and the ticket until the host has declined and recovered. This phase
    # (stop, decline, recover, retry run) gets its own WATCH_S: on a busy CI runner the shared
    # deadline ran out with the retry already claimed. pytest's 600 s limit still bounds the test.
    deadline = time.monotonic() + scaled(WATCH_S)
    declined = recovered = False
    infra_seen = False
    while not (recovered and stack.tickets()[ticket]["state"] == "in_review"):
        assert time.monotonic() < deadline, (declined, recovered, stack.diagnose([ticket]))
        report = prefect_io.read_host_reports().get(host)
        if report is not None:
            disk_ok = [g.ok for g in report.guards if g.name == "disk_free"]
            if not report.accepting and disk_ok == [False]:
                declined = True
            elif declined and report.accepting and disk_ok == [True]:
                recovered = True
        if not infra_seen and stack.show(ticket)["infra_failures"] == 1:
            infra_seen = True
        time.sleep(0.5)

    # 1. r1 ended infra_failure: the size watch stopped it. It used no attempt.
    assert infra_seen
    releases = _releases(stack, ticket)
    assert releases, releases
    assert releases[0][1].get("counted") == "infra", releases
    first = prefect_io.find_runs([prefect_io.key_tag(job_key("e2e", "tickets", str(ticket), 1))])
    assert [r.state.message if r.state else None for r in first] == [
        f"workspace over {MAX_WORKSPACE_MIB / 1024:g} GB"
    ], first
    # 2. The disk guard failed and the host stopped accepting (checked in the loop).
    # 3. Eviction deleted the finished folder, with the runaway file, after archiving it.
    assert not folder.exists(), sorted(p.name for p in folder.parent.iterdir())
    assert _free(stack.disk) > MIN_FREE_MIB * MIB
    assert _archived_meta(stack, host, folder.name).get("outcome") == "infra_failure"
    log = stack.processes[host].log()
    assert "the janitor evicted" in log, log[-3000:]
    # 4. The retry succeeded.
    done = stack.show(ticket)
    assert done["runs"] >= 2, done
    assert done["attempts"] == 1, done
    assert [p["head"] for p in stack.forge.pull_requests()] == [done["branch"]]
