from pathlib import Path

import pytest

from torca.contracts.jobspec import RepoRef
from torca.plugins import Publisher, PublisherError, PublishRequest, load
from torca.testing.fake_publisher import FakePublisher

from .conftest import git


def repo(publisher: FakePublisher) -> RepoRef:
    return RepoRef(url=publisher.remote_url("app"), base_branch="main", slug="app")


def request(r: RepoRef, **kw: object) -> PublishRequest:
    return PublishRequest(repo=r, branch="torca/t-1/r1", base="main", title="T", **kw)


def seed(publisher: FakePublisher, workspace: Path) -> None:
    """Make the bare remote hold the workspace's first commit, then clone it fresh."""
    publisher.create_repo("app")
    git(workspace, "push", "-q", publisher.remote_url("app"), "HEAD:refs/heads/main")


def commit(workspace: Path, name: str) -> None:
    (workspace / name).write_text(name)
    git(workspace, "add", name)
    git(workspace, "commit", "-q", "-m", name)


def test_fake_publisher_roundtrip(tmp_path: Path, workspace: Path) -> None:
    pub = FakePublisher(tmp_path / "root", workspace)
    assert isinstance(pub, Publisher)
    r = repo(pub)
    seed(pub, workspace)
    assert pub.git_auth(r) is None
    assert pub.healthcheck().ok

    git(workspace, "switch", "-q", "-c", "torca/t-1/r1")
    commit(workspace, "work.txt")
    first = pub.publish(request(r, labels=["x"]))
    second = pub.publish(request(r))  # same head again: one PR

    assert first.pr_url == second.pr_url == "fake://app/pull/1"
    assert first.commit == second.commit == git(workspace, "rev-parse", "HEAD")
    assert len(pub.pull_requests()) == 1
    assert pub.pull_requests()[0]["labels"] == ["x"]
    found = pub.find_pr(r, "torca/t-1/r1")
    assert found is not None
    assert (found.url, found.number, found.state) == (first.pr_url, 1, "open")
    assert pub.find_pr(r, "torca/other") is None
    assert pub.pr_state(r, "torca/t-1/r1") == "open"
    assert pub.pr_state(r, "torca/other") == "none"

    # The branch is in the bare remote, and a fresh clone sees the work.
    clone = tmp_path / "clone"
    git(tmp_path, "clone", "-q", "--branch", "torca/t-1/r1", pub.remote_url("app"), str(clone))
    assert (clone / "work.txt").read_text() == "work.txt"
    assert (tmp_path / "root" / "app.git").is_dir()
    assert (tmp_path / "root" / "prs.json").is_file()

    # A second head gets the next number; state is scriptable.
    git(workspace, "switch", "-q", "-c", "torca/t-2/r1")
    assert pub.publish(request(r).model_copy(update={"branch": "torca/t-2/r1"})).pr_url == (
        "fake://app/pull/2"
    )
    pub.set_pr_state(r, "torca/t-1/r1", "merged")
    assert pub.pr_state(r, "torca/t-1/r1") == "merged"
    with pytest.raises(KeyError):
        pub.set_pr_state(r, "nope", "closed")


def test_fake_publisher_push_to_no_new_pr(tmp_path: Path, workspace: Path) -> None:
    pub = FakePublisher(tmp_path / "root", workspace)
    r = repo(pub)
    seed(pub, workspace)
    git(workspace, "push", "-q", pub.remote_url("app"), "HEAD:refs/heads/torca/t-1/r1")
    before = git(workspace, "rev-parse", "HEAD")
    commit(workspace, "fix.txt")

    result = pub.publish(request(r, push_to="torca/t-1/r1"))

    assert result.pr_url is None
    assert result.branch == "torca/t-1/r1"
    assert pub.pull_requests() == []
    assert pub.find_pr(r, "torca/t-1/r1") is None
    remote_tip = git(pub.remote_path("app"), "rev-parse", "refs/heads/torca/t-1/r1")
    assert remote_tip == result.commit != before

    # Not a fast-forward: the remote branch moved on and the workspace branch is rewound.
    git(workspace, "reset", "-q", "--hard", before)
    commit(workspace, "other.txt")
    with pytest.raises(PublisherError, match="refused"):
        pub.publish(request(r, push_to="torca/t-1/r1"))


def test_open_pr_false_and_protected_branches(tmp_path: Path, workspace: Path) -> None:
    pub = FakePublisher(tmp_path / "root", workspace)
    r = repo(pub)
    seed(pub, workspace)
    git(workspace, "switch", "-q", "-c", "b")
    assert pub.publish(request(r, open_pr=False)).pr_url is None
    assert pub.pull_requests() == []
    with pytest.raises(PublisherError, match="refusing"):
        pub.publish(request(r).model_copy(update={"branch": "main"}))
    with pytest.raises(PublisherError, match="refusing"):
        pub.publish(request(r, push_to="main"))


def test_unavailable_switch_and_missing_workspace(tmp_path: Path, workspace: Path) -> None:
    pub = FakePublisher(tmp_path / "root")
    r = repo(pub)
    with pytest.raises(PublisherError, match="no workspace"):
        pub.publish(request(r))
    seed(pub, workspace)
    git(workspace, "switch", "-q", "-c", "b")
    pub.publish(request(r), workspace=workspace)

    pub.set_unavailable()
    assert pub.unavailable
    assert not pub.healthcheck().ok
    assert not FakePublisher(tmp_path / "root").healthcheck().ok  # seen by another instance
    for call in (
        lambda: pub.publish(request(r), workspace=workspace),
        lambda: pub.find_pr(r, "torca/t-1/r1"),
        lambda: pub.pr_state(r, "torca/t-1/r1"),
        lambda: pub.git_auth(r),
    ):
        with pytest.raises(PublisherError, match="unavailable"):
            call()
    pub.set_unavailable(False)
    assert pub.healthcheck().ok
    assert pub.find_pr(r, "torca/t-1/r1") is not None


def test_slug_from_url(tmp_path: Path, workspace: Path) -> None:
    pub = FakePublisher(tmp_path / "root", workspace)
    r = RepoRef(url="https://forge.example/team/app.git", base_branch="main")
    git(workspace, "switch", "-q", "-c", "b")
    assert pub.publish(request(r)).pr_url == "fake://app/pull/1"
    assert pub.remote_path("app").is_dir()


def test_builtin_table_entry() -> None:
    assert load("publisher", "fake") is FakePublisher
