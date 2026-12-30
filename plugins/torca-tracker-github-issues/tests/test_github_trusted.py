"""The trusted-trigger check for GitHub issues (M1-E6-S5)."""

from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta

import pytest
from torca_tracker_github_issues.trusted import LabelEvent, TrustCheck, Verdict, explain

from torca.plugins import TrackerError, TrackerUnavailable

REPO = "example-org/app"
READY = "torca:ready"
T0 = datetime(2026, 1, 1, tzinfo=UTC)


@dataclass
class FakeLookups:
    events: dict[tuple[str, int], list[LabelEvent]] = field(default_factory=dict)
    permissions: dict[tuple[str, str], str] = field(default_factory=dict)
    permission_calls: list[tuple[str, str]] = field(default_factory=list)
    error: Exception | None = None

    def label_events(self, repo: str, number: int) -> Sequence[LabelEvent]:
        if self.error is not None:
            raise self.error
        return self.events.get((repo, number), [])

    def permission(self, repo: str, login: str) -> str:
        self.permission_calls.append((repo, login))
        return self.permissions.get((repo, login), "none")


def labeled(actor: str | None, minutes: int = 0, label: str = READY) -> LabelEvent:
    return LabelEvent("labeled", label, actor, T0 + timedelta(minutes=minutes))


def unlabeled(actor: str | None, minutes: int = 0, label: str = READY) -> LabelEvent:
    return LabelEvent("unlabeled", label, actor, T0 + timedelta(minutes=minutes))


def lookups(*events: LabelEvent, number: int = 1) -> FakeLookups:
    return FakeLookups(
        events={(REPO, number): list(events)},
        permissions={
            (REPO, "octo-maintainer"): "maintain",
            (REPO, "drive-by-user"): "triage",
        },
    )


def test_untrusted_labeler_not_trusted() -> None:
    check = TrustCheck(lookups(labeled("drive-by-user")), allowed_actors=[])
    verdict = check.check(REPO, 1, READY)
    assert verdict == Verdict(False, "drive-by-user", verdict.reason)
    assert "triage" in verdict.reason


@pytest.mark.parametrize("permission", ["admin", "maintain", "write", "WRITE"])
def test_maintainer_labeler_trusted(permission: str) -> None:
    fake = lookups(labeled("octo-maintainer"))
    fake.permissions[(REPO, "octo-maintainer")] = permission
    verdict = TrustCheck(fake, allowed_actors=[]).check(REPO, 1, READY)
    assert verdict.trusted
    assert verdict.actor == "octo-maintainer"


def test_allowed_actor_without_write_trusted() -> None:
    fake = lookups(labeled("Drive-By-User"))
    verdict = TrustCheck(fake, allowed_actors=["drive-by-user"]).check(REPO, 1, READY)
    assert verdict.trusted
    assert "allowed_actors" in verdict.reason
    assert fake.permission_calls == []


@pytest.mark.parametrize(
    "events",
    [
        [],
        [labeled(None)],
        [labeled("octo-maintainer", label="bug")],
        [unlabeled("octo-maintainer")],
        [labeled("octo-maintainer", 0), labeled(None, 5)],
    ],
)
def test_unknown_actor_denied(events: list[LabelEvent]) -> None:
    fake = lookups(*events)
    verdict = TrustCheck(fake, allowed_actors=["octo-maintainer"]).check(REPO, 1, READY)
    assert verdict == Verdict(False, None, "cannot tell who applied the label")
    assert fake.permission_calls == []


def test_latest_label_event_wins() -> None:
    stranger_only = lookups(labeled("drive-by-user", 0))
    assert not TrustCheck(stranger_only, allowed_actors=[]).check(REPO, 1, READY).trusted

    relabelled = lookups(
        labeled("drive-by-user", 0),
        unlabeled("octo-maintainer", 1),
        labeled("octo-maintainer", 2, label="Torca:Ready"),
    )
    verdict = TrustCheck(relabelled, allowed_actors=[]).check(REPO, 1, READY)
    assert verdict.trusted
    assert verdict.actor == "octo-maintainer"

    # Order by time, not by list position.
    out_of_order = lookups(labeled("octo-maintainer", 2), labeled("drive-by-user", 0))
    assert TrustCheck(out_of_order, allowed_actors=[]).check(REPO, 1, READY).trusted


def test_permission_cached_per_pass() -> None:
    fake = FakeLookups(
        events={(REPO, n): [labeled("drive-by-user")] for n in (1, 2, 3)},
        permissions={(REPO, "drive-by-user"): "read"},
    )
    check = TrustCheck(fake, allowed_actors=[])
    for n in (1, 2, 3):
        assert not check.check(REPO, n, READY).trusted
    assert fake.permission_calls == [(REPO, "drive-by-user")]

    fake.permissions[(REPO, "drive-by-user")] = "write"
    assert not check.check(REPO, 1, READY).trusted  # still cached in this pass
    check.new_pass()
    assert check.check(REPO, 1, READY).trusted
    assert len(fake.permission_calls) == 2


@pytest.mark.parametrize("error", [TrackerUnavailable("rate limited"), TrackerError("404")])
def test_lookup_error_propagates(error: Exception) -> None:
    fake = lookups(labeled("drive-by-user"))
    fake.error = error
    with pytest.raises(type(error)):
        TrustCheck(fake, allowed_actors=[]).check(REPO, 1, READY)

    class FailingPermission(FakeLookups):
        def permission(self, repo: str, login: str) -> str:
            super().permission(repo, login)
            raise error

    failing = FailingPermission(events={(REPO, 1): [labeled("drive-by-user")]})
    check = TrustCheck(failing, allowed_actors=[])
    for _ in range(2):
        with pytest.raises(type(error)):
            check.check(REPO, 1, READY)
    assert len(failing.permission_calls) == 2  # a failure is not cached


def test_explain_dedup_key_stable() -> None:
    fake = lookups(labeled("drive-by-user"), number=7)
    check = TrustCheck(fake, allowed_actors=["release-bot"])
    first = explain(check.check(REPO, 7, READY), REPO, 7, READY, ["release-bot"])
    check.new_pass()
    second = explain(check.check(REPO, 7, READY), REPO, 7, READY, ["release-bot"])
    assert first == second
    body, key = first
    assert key == "untrusted:example-org/app#7:drive-by-user"
    assert "`drive-by-user`" in body
    assert "`release-bot`" in body
    assert "write, maintain or admin" in body
    assert f"removes the `{READY}` label and applies it again" in body

    _, unknown_key = explain(Verdict(False, None, "x"), REPO, 7, READY, [])
    assert unknown_key == "untrusted:example-org/app#7:?"
