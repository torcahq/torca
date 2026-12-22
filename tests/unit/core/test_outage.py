"""Outage counting and its notices (``torca.core.outage``) and the feeder flow that uses it."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from tests.support.github_api import GithubEmulator, github_api
from torca.codestore import CodeStoreError
from torca.config.schema import TorcaConfig
from torca.core import outage
from torca.core.github_feeder import TrackerFeed
from torca.flows import github_issues as flow_module
from torca.plugins import Notification, PublisherAuthError, PublisherError, PublisherUnavailable
from torca.store import DB_NAME, Store
from torca.testing.fake_notifier import FakeNotifier
from torca.trackers.github_api import GithubIssuesApi

__all__ = ["github_api"]  # keeps the imported fixture from looking unused

T0 = datetime(2026, 12, 16, 10, 0, tzinfo=UTC)
SOURCE = "forge:github"


@pytest.fixture
def store(tmp_path: Path) -> Store:
    return Store(tmp_path / DB_NAME)


def _pass(store: Store, ok: bool, n: int, source: str = SOURCE) -> Notification | None:
    """One pass, sent as a caller does: a returned notice is marked delivered."""
    now = T0 + timedelta(minutes=n)
    notice = outage.record(store, source, ok, now, "" if ok else "GitHub answered 502")
    if notice is not None:
        store.mark_notified(notice.dedup_key, now)
    return notice


def test_three_failures_one_notice(store: Store) -> None:
    sent = [_pass(store, False, n) for n in range(6)]

    assert [n.kind for n in sent if n is not None] == ["forge_down"]
    assert sent[2] is not None
    # Sources count on their own.
    assert _pass(store, False, 6, "feeder:issues") is None


def test_undelivered_notice_is_returned_again(store: Store) -> None:
    for n in range(2):
        assert outage.record(store, SOURCE, False, T0 + timedelta(minutes=n), "") is None
    first = outage.record(store, SOURCE, False, T0 + timedelta(minutes=2), "")
    again = outage.record(store, SOURCE, False, T0 + timedelta(minutes=3), "")

    assert first is not None
    assert again is not None
    assert first.dedup_key == again.dedup_key


def test_success_resets_and_notifies_resumed(store: Store) -> None:
    for n in range(2):
        _pass(store, False, n)
    assert _pass(store, True, 2) is None  # too short to be told about
    for n in range(3, 7):
        _pass(store, False, n)

    resumed = _pass(store, True, 7)

    assert resumed is not None
    assert resumed.kind == "resumed"
    assert resumed.body_md == "GitHub reachable again; 4 passes failed."
    assert _pass(store, True, 8) is None
    # A new outage is told again.
    again = [_pass(store, False, n) for n in range(9, 12)]
    assert again[2] is not None
    assert again[2].kind == "forge_down"


def test_auth_error_not_counted() -> None:
    assert not outage.is_outage(PublisherAuthError("GitHub answered 401 for POST /pulls"))
    assert not outage.is_outage(CodeStoreError("git push failed: returned error: 403"))
    assert not outage.is_outage(PublisherError("GitHub answered 404 for GET /pulls: Not Found"))
    assert outage.is_outage(PublisherUnavailable("GitHub is unreachable: ConnectError"))
    assert outage.is_outage(PublisherUnavailable("Gitea answered 502 for GET /pulls"))
    assert outage.is_outage(CodeStoreError("git push failed: Could not resolve host: x"))


def test_outage_is_decided_by_type_not_wording() -> None:
    assert outage.is_outage(PublisherUnavailable("the forge said something new"))
    assert not outage.is_outage(PublisherError("GitHub answered 502 for GET /pulls: "))


@pytest.mark.parametrize(
    ("kind", "name"),
    [("github", "GitHub"), ("gitea", "Gitea"), ("gitlab", "GitLab"), ("other", "other")],
)
def test_notices_name_the_forge(store: Store, kind: str, name: str) -> None:
    forge = outage.forge_name(kind)
    assert forge == name
    down = [
        outage.record(store, SOURCE, False, T0 + timedelta(minutes=n), "x", forge) for n in range(3)
    ]
    assert down[2] is not None
    assert down[2].title == f"{name} unreachable ({SOURCE})"
    resumed = outage.record(store, SOURCE, True, T0 + timedelta(minutes=5), forge=forge)
    assert resumed is not None
    assert resumed.body_md == f"{name} reachable again; 3 passes failed."


def test_counter_of_an_older_version_loads(store: Store) -> None:
    """Unknown fields are ignored; a missing field gets its default."""
    store.append_event(
        outage.STATE_EVENT, data={"source": SOURCE, "failures": 2, "since": None, "extra": 1}
    )
    assert outage.record(store, SOURCE, False, T0) is not None
    store.append_event(outage.STATE_EVENT, data={"source": SOURCE})
    assert outage.record(store, SOURCE, False, T0) is None


@pytest.mark.parametrize(("status", "notices"), [(502, ["feeder_down", "resumed"]), (401, [])])
def test_feeder_flow(
    status: int,
    notices: list[str],
    tmp_path: Path,
    github_api: GithubEmulator,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    token = tmp_path / "token"
    token.write_text("ghp_" + "FAKE" + "0123456789abcdefghijklmnopqrstuv\n")
    token.chmod(0o600)
    github_api.add_repo("example-org/app")
    github_api.add_user("torca-bot", token.read_text().strip())
    github_api.grant("example-org/app", "torca-bot", "write")
    config = TorcaConfig.model_validate(
        {
            "bridge": {"data_dir": str(tmp_path)},
            "trackers": {
                "issues": {
                    "type": "github_issues",
                    "token": f"file:{token}",
                    "repos": ["example-org/app"],
                    "allowed_actors": ["alice"],
                }
            },
            "publishers": {"github": {"type": "github"}},
            "projects": {"app": {"repo": "example-org/app", "publisher": "github"}},
        }
    )
    notifier = FakeNotifier(tmp_path / "notices.json")
    monkeypatch.setattr(flow_module, "load_config", lambda: config)
    monkeypatch.setattr(
        flow_module,
        "feeds_for",
        lambda c: {"issues": TrackerFeed.build(GithubIssuesApi(token=f"file:{token}"), ["alice"])},
    )
    monkeypatch.setattr("torca.notify.build_notifiers", lambda cfg: {"fake": notifier})

    github_api.fail_next("/repos/*", status, times=4)
    for _ in range(6):
        flow_module.github_issues.fn()

    assert [n.kind for n in notifier.sent()] == notices
