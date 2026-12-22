"""JOB-META: one model and one reader for ``meta.json``, the uv receipt and the child's env."""

import json
from pathlib import Path
from typing import Any

import pytest

from torca.contracts.jobspec import JobSpec
from torca.flows.job import _kill_agent
from torca.host import load_gate, slots, slots_io
from torca.host.upgrade import UpgradeError, UvInstaller, UvReceipt
from torca.host.watchkeeper import read_jobs
from torca.host.workspace import JobMetaError, Workspace, job_dir_name, read_job_meta
from torca.model import JobPhase, Outcome

SECRET = "s3cr3t-value-never-shown"  # noqa: S105 - a marker, not a credential


def _spec(**over: Any) -> JobSpec:
    data: dict[str, Any] = {
        "schema": "torca.jobspec/1",
        "installation": "a1b2",
        "job_key": "torca:a1b2:tickets:42:r1",
        "item": {"tracker": "tickets", "id": "42", "title": "Fix login"},
        "run": 1,
        "project": "web",
        "route": "default",
        "repo": {"url": "https://example.org/web.git", "base_branch": "main"},
        "branch": "torca/42-fix-login/r1",
        "prompt": "Fix it",
        "runner": {"name": "claude", "type": "claude_agent", "limits": {"timeout_s": 60}},
        "publish": {"publisher": "github"},
    }
    data.update(over)
    return JobSpec.model_validate(data)


def _write(scratch: Path, name: str, data: object) -> Path:
    root = scratch / "jobs" / name
    root.mkdir(parents=True)
    path = root / "meta.json"
    path.write_text(json.dumps(data), encoding="utf-8")
    return path


@pytest.mark.parametrize("phase", list(JobPhase))
def test_files_of_the_present_version_load_in_every_phase(tmp_path: Path, phase: JobPhase) -> None:
    ws = Workspace.create(tmp_path, _spec())
    ws.record_pgid(4242)
    ws.set_phase(phase)
    meta = read_job_meta(ws.meta_path)
    assert meta.phase is phase
    assert (meta.pgid, meta.outcome, meta.job_key) == (4242, None, ws.spec.job_key)
    assert (meta.project, meta.repo_url, meta.base_branch) == (
        "web",
        "https://example.org/web.git",
        "main",
    )
    assert meta.keep_failed_h == 48
    assert meta.active is (phase not in (JobPhase.REPORTED, JobPhase.LOST))
    assert ws.read_meta() == json.loads(ws.meta_path.read_text(encoding="utf-8"))
    (job,) = read_jobs(tmp_path)
    assert (job.phase, job.pgid, job.active) == (phase, 4242, meta.active)


def test_a_recorded_outcome_ends_the_job(tmp_path: Path) -> None:
    ws = Workspace.create(tmp_path, _spec())
    ws.update_meta(outcome=Outcome.SUCCESS.value, base_commit="abc")
    meta = read_job_meta(ws.meta_path)
    assert (meta.outcome, meta.base_commit, meta.active) == (Outcome.SUCCESS, "abc", False)
    assert slots_io.running_jobs(tmp_path) == []


def test_unknown_fields_are_ignored_and_kept_on_write(tmp_path: Path) -> None:
    path = _write(
        tmp_path,
        "a",
        {"phase": "agent_running", "from_the_future": 1, "spec": {"project": "web", "x": {}}},
    )
    meta = read_job_meta(path)
    assert (meta.phase, meta.project, meta.job_key, meta.pgid) == (
        JobPhase.AGENT_RUNNING,
        "web",
        None,
        None,
    )
    assert meta.data["from_the_future"] == 1
    (job,) = read_jobs(tmp_path)
    assert job.job_key == "a"
    assert job.data["from_the_future"] == 1
    (running,) = slots_io.running_jobs(tmp_path)
    assert running.project == "web"


@pytest.mark.parametrize(
    "data",
    [
        {"phase": "hibernating", "pgid": 4242},  # an unknown phase
        {"pgid": 4242},  # no phase
        {"phase": "agent_running", "pgid": "4242"},
        {"phase": "agent_running", "pgid": True},
        {"phase": "agent_running", "outcome": "renamed"},
        {"phase": "agent_running", "spec": {"repo": {"base_branch": 7}}},
        ["not", "an", "object"],
    ],
)
def test_a_file_that_does_not_fit_is_skipped_like_a_broken_one(
    tmp_path: Path, data: object
) -> None:
    path = _write(tmp_path, "a", data)
    with pytest.raises(JobMetaError) as err:
        read_job_meta(path)
    assert str(path) in str(err.value)
    assert read_jobs(tmp_path) == []
    assert slots_io.running_jobs(tmp_path) == []


def test_broken_and_missing_files(tmp_path: Path) -> None:
    path = _write(tmp_path, "a", {})
    path.write_text("{not json", encoding="utf-8")
    with pytest.raises(JobMetaError, match="not JSON"):
        read_job_meta(path)
    with pytest.raises(FileNotFoundError):
        read_job_meta(tmp_path / "missing.json")
    assert read_jobs(tmp_path) == []


def test_error_names_the_field_not_the_value(tmp_path: Path) -> None:
    path = _write(tmp_path, "a", {"phase": SECRET})
    with pytest.raises(JobMetaError) as err:
        read_job_meta(path)
    assert "phase" in str(err.value)
    assert SECRET not in str(err.value)


def test_kill_agent_skips_a_file_that_does_not_fit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    killed: list[int] = []

    def kill(pgid: int) -> bool:
        killed.append(pgid)
        return True

    monkeypatch.setattr("torca.flows.job.kill_group", kill)
    key = "torca:a1b2:tickets:42:r1"
    _write(tmp_path, job_dir_name(key), {"phase": "hibernating", "pgid": 4242})
    _kill_agent(tmp_path, key)
    assert killed == []
    (tmp_path / "jobs" / job_dir_name(key) / "meta.json").write_text(
        json.dumps({"phase": "agent_running", "pgid": 4242}), encoding="utf-8"
    )
    _kill_agent(tmp_path, key)
    assert killed == [4242]


# ------------------------------------------------------------------------------------ uv receipt


def _receipt(**tool: object) -> dict[str, object]:
    return {
        "tool": {
            "requirements": [{"name": "torca", "specifier": ">=0.1", "new_key": 1}],
            "entrypoints": [{"name": "torca", "install-path": "/opt/bin/torca"}],
            **tool,
        },
        "uv_future": {"x": 1},
    }


def test_a_receipt_with_unknown_keys_loads() -> None:
    receipt = UvReceipt.read(_receipt())
    assert receipt.tool.requirements[0].specifier == ">=0.1"
    assert UvInstaller(receipt).executable == "/opt/bin/torca"


@pytest.mark.parametrize(
    "receipt",
    [
        _receipt(entrypoints=[{"name": "torca", "path": SECRET}]),  # no install-path
        _receipt(requirements={"torca": SECRET}),
        {"tool": [SECRET]},
        _receipt(requirements=[{"version": SECRET}]),
    ],
)
def test_an_unknown_receipt_layout_says_upgrade_by_hand(receipt: dict[str, object]) -> None:
    with pytest.raises(UpgradeError, match="upgrade it by hand") as err:
        UvInstaller(receipt)
    assert SECRET not in str(err.value)


# --------------------------------------------------------------------------- child env settings


def test_slots_settings_ignore_unknown_keys_and_name_bad_fields() -> None:
    raw = {"limit": 3, "min_free_ram_gb": 4, "scratch": "/s", "state_dir": "/t", "later": 1}
    got = slots.Settings.from_env({slots.ENV_VAR: json.dumps(raw)})
    assert got == slots.Settings(3, 4.0, "/s", "/t")
    with pytest.raises(ValueError, match="limit") as err:
        slots.Settings.from_env({slots.ENV_VAR: json.dumps({**raw, "limit": SECRET})})
    assert SECRET not in str(err.value)
    with pytest.raises(ValueError, match="state_dir"):
        slots.Settings.from_env({slots.ENV_VAR: json.dumps({"limit": 3, "min_free_ram_gb": 4})})


def test_gate_settings_ignore_unknown_keys_and_name_bad_fields() -> None:
    env = {load_gate.ENV_VAR: json.dumps({"busy_above_pct": 80, "resume_below_pct": 50, "z": 1})}
    assert load_gate.GateSettings.from_env(env) == load_gate.GateSettings(80.0, 50.0)
    bad = json.dumps({"busy_above_pct": SECRET, "resume_below_pct": 50})
    with pytest.raises(ValueError, match="busy_above_pct") as err:
        load_gate.GateSettings.from_env({load_gate.ENV_VAR: bad})
    assert SECRET not in str(err.value)
