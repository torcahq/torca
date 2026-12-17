from pathlib import Path

import pytest

from torca.host import sandbox
from torca.host.sandbox import Bind, SandboxError, SandboxPlan, bwrap_argv, systemd_argv, wrap


def layout(root: Path) -> tuple[Path, Path, Path, Path]:
    job = root / "job"
    paths = (job / "repo", job / "tmp", job / "home", root / "tools")
    for path in paths:
        path.mkdir(parents=True)
    return paths


def plan_for(root: Path, **limits: object) -> SandboxPlan:
    repo, tmp, home, tools = layout(root)
    return SandboxPlan(
        workspace=repo,
        job_tmp=tmp,
        binds=[Bind(tools, writable=False), Bind(home, writable=True)],
        **limits,  # type: ignore[arg-type]
    )


def test_bwrap_argv_golden(tmp_path: Path) -> None:
    plan = plan_for(tmp_path)
    t = str(tmp_path)
    assert bwrap_argv(plan) == [
        "bwrap",
        "--ro-bind", "/", "/",
        "--dev", "/dev",
        "--proc", "/proc",
        "--tmpfs", "/tmp",  # noqa: S108
        "--ro-bind", f"{t}/tools", f"{t}/tools",
        "--bind", f"{t}/job/home", f"{t}/job/home",
        "--bind", f"{t}/job/repo", f"{t}/job/repo",
        "--bind", f"{t}/job/tmp", f"{t}/job/tmp",
        "--unshare-pid", "--die-with-parent", "--new-session",
        "--",
    ]  # fmt: skip
    assert "--unshare-net" not in bwrap_argv(plan)
    assert "--unshare-all" not in bwrap_argv(plan)


def test_systemd_argv_golden(tmp_path: Path) -> None:
    plan = plan_for(tmp_path, memory_max="4G", cpu_quota="200%", tasks_max=512)
    assert systemd_argv(plan, "torca-job-abc.scope") == [
        "systemd-run", "--user", "--scope", "--quiet", "--collect",
        "-p", "MemoryMax=4G",
        "-p", "CPUQuota=200%",
        "-p", "TasksMax=512",
        "--unit=torca-job-abc.scope",
        "--",
    ]  # fmt: skip


def test_systemd_argv_leaves_out_unset_limits(tmp_path: Path) -> None:
    plan = plan_for(tmp_path, memory_max="2G")
    argv = systemd_argv(plan, "u")
    assert argv == [
        "systemd-run", "--user", "--scope", "--quiet", "--collect",
        "-p", "MemoryMax=2G", "--unit=u", "--",
    ]  # fmt: skip


@pytest.mark.parametrize("name", ["", "a b", "x/y", "a;b"])
def test_systemd_argv_refuses_bad_unit_name(tmp_path: Path, name: str) -> None:
    with pytest.raises(SandboxError):
        systemd_argv(plan_for(tmp_path), name)


def test_wrap_order(tmp_path: Path) -> None:
    plan = plan_for(tmp_path, memory_max="1G")
    job = ["claude", "--print"]
    bw, sd = bwrap_argv(plan), systemd_argv(plan, "torca-job")
    assert wrap("none", plan, job) == job
    assert wrap("bwrap", plan, job) == bw + job
    assert wrap("systemd", plan, job) == sd + job
    assert wrap("bwrap+systemd", plan, job) == sd + bw + job
    assert wrap("systemd", plan, job, unit_name="other")[-4] == "--unit=other"


def test_wrap_refuses_unknown_mode_and_empty_argv(tmp_path: Path) -> None:
    plan = plan_for(tmp_path)
    with pytest.raises(SandboxError, match="unknown sandbox mode"):
        wrap("docker", plan, ["true"])  # type: ignore[arg-type]
    with pytest.raises(SandboxError, match="empty"):
        wrap("bwrap", plan, [])


def test_relative_bind_refused(tmp_path: Path) -> None:
    repo, tmp, _, _ = layout(tmp_path)
    with pytest.raises(SandboxError, match="absolute"):
        SandboxPlan(workspace=repo, job_tmp=tmp, binds=[Bind(Path("tools"), writable=False)])
    with pytest.raises(SandboxError, match="absolute"):
        SandboxPlan(workspace=Path("repo"), job_tmp=tmp, binds=[])


def test_missing_path_refused(tmp_path: Path) -> None:
    repo, tmp, _, _ = layout(tmp_path)
    with pytest.raises(SandboxError, match="does not exist"):
        SandboxPlan(workspace=repo, job_tmp=tmp, binds=[Bind(tmp_path / "nope")])
    with pytest.raises(SandboxError, match="does not exist"):
        SandboxPlan(workspace=repo, job_tmp=tmp_path / "nope")


def test_bind_under_workspace_refused(tmp_path: Path) -> None:
    repo, tmp, _, _ = layout(tmp_path)
    (repo / "sub").mkdir()
    for path in (repo, repo / "sub", tmp):
        with pytest.raises(SandboxError, match="inside the"):
            SandboxPlan(workspace=repo, job_tmp=tmp, binds=[Bind(path, writable=True)])


def test_bind_into_workspace_by_symlink_or_dotdot_refused(tmp_path: Path) -> None:
    repo, tmp, _, tools = layout(tmp_path)
    (repo / "sub").mkdir()
    link = tmp_path / "link"
    link.symlink_to(repo / "sub")
    for path in (link, tools / ".." / "job" / "repo" / "sub"):
        with pytest.raises(SandboxError, match="inside the workspace"):
            SandboxPlan(workspace=repo, job_tmp=tmp, binds=[Bind(path)])


def test_bind_under_symlinked_workspace_refused(tmp_path: Path) -> None:
    repo, tmp, _, _ = layout(tmp_path)
    (repo / "sub").mkdir()
    link = tmp_path / "workspace-link"
    link.symlink_to(repo)
    with pytest.raises(SandboxError, match="inside the workspace"):
        SandboxPlan(workspace=link, job_tmp=tmp, binds=[Bind(repo / "sub")])


def test_writable_root_or_home_refused(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    repo, tmp, _, _ = layout(tmp_path)
    home = tmp_path / "users" / "me"
    home.mkdir(parents=True)
    link = tmp_path / "home-link"
    link.symlink_to(home)
    monkeypatch.setenv("HOME", str(home))
    for path in (Path("/"), home, home.parent, link, home / ".."):
        with pytest.raises(SandboxError, match="writable"):
            SandboxPlan(workspace=repo, job_tmp=tmp, binds=[Bind(path, writable=True)])
    with pytest.raises(SandboxError, match="writable"):
        SandboxPlan(workspace=home, job_tmp=tmp)
    with pytest.raises(SandboxError, match="writable"):
        SandboxPlan(workspace=repo, job_tmp=home.parent)


def test_read_only_parent_and_writable_dir_in_home_allowed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo, tmp, _, _ = layout(tmp_path)
    home = tmp_path / "users" / "me"
    (home / ".runner").mkdir(parents=True)
    monkeypatch.setenv("HOME", str(home))
    binds = [Bind(Path("/")), Bind(home), Bind(home / ".runner", writable=True)]
    assert SandboxPlan(workspace=repo, job_tmp=tmp, binds=binds).binds == binds


def test_writable_bind(tmp_path: Path) -> None:
    repo, tmp, home, tools = layout(tmp_path)
    plan = SandboxPlan(workspace=repo, job_tmp=tmp, binds=[Bind(home, writable=True), Bind(tools)])
    argv = bwrap_argv(plan)
    i = argv.index(str(home))
    assert argv[i - 1 : i + 2] == ["--bind", str(home), str(home)]
    j = argv.index(str(tools))
    assert argv[j - 1 : j + 2] == ["--ro-bind", str(tools), str(tools)]


@pytest.mark.parametrize(
    ("limits", "match"),
    [
        ({"memory_max": "4 GB"}, "memory_max"),
        ({"cpu_quota": "2"}, "cpu_quota"),
        ({"tasks_max": 0}, "tasks_max"),
        ({"tasks_max": True}, "tasks_max"),
    ],
)
def test_bad_limits_refused(tmp_path: Path, limits: dict[str, object], match: str) -> None:
    with pytest.raises(SandboxError, match=match):
        plan_for(tmp_path, **limits)


def test_probes_report_missing_binary(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("torca.host.sandbox.shutil.which", lambda _name: None)
    assert sandbox.bwrap_works() == (False, "bwrap is not installed")
    assert sandbox.systemd_user_works() == (False, "systemd-run is not installed")


def test_probe_reports_last_stderr_line(monkeypatch: pytest.MonkeyPatch) -> None:
    ok, why = sandbox._probe(["sh", "-c", "echo first >&2; echo 'No permissions' >&2; exit 1"])
    assert (ok, why) == (False, "sh failed: No permissions")
    assert sandbox._probe(["true"]) == (True, "")
