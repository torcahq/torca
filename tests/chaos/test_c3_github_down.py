"""Chaos C3, re-thought (SPEC §12.2): GitHub is unreachable under the feeder and promote passes.

torca tickets is a local file on the Bridge, so "the tracker is down" cannot happen; GitHub can.
Each test switches GitHub off for a few passes and on again, and checks that nothing is lost or
done twice and that the operator gets one notice each way (:mod:`torca.core.outage`):

- the feeder (the ``github_issues`` flow) imports every issue once, and sends one ``feeder_down``
  and one ``resumed``;
- promote on pass (the reconciler) opens one pull request for a ticket that finished during the
  outage, records one ``item.promoted`` event, and sends one ``forge_down`` and one ``resumed``;
- the workers keep running torca repos jobs meanwhile: they never talk to GitHub.

The first two run the real passes in this process against the GitHub emulator
(``tests/support/github_api.py``), with a switch (:class:`SwitchedGithub`) that answers every
request with 502 or refuses the connection; each runs once per kind of outage. The third runs
the torca repos end-to-end stack of ``tests/integration/test_repos_promote_e2e.py`` (real Prefect
server, Bridge and workers, GitHub served over HTTP) with GitHub answering 502 while two jobs run,
then up again so that reconcile promotes both results.
"""

from __future__ import annotations

import sys
import tomllib
from collections.abc import Iterator
from dataclasses import replace
from datetime import timedelta
from pathlib import Path
from typing import Any, Literal

import httpx
import pytest
import respx
import tomli_w
from torca_tracker_github_issues import flow as flow_module
from torca_tracker_github_issues.api import GithubIssuesApi
from torca_tracker_github_issues.feeder import TrackerFeed

from tests.integration.test_repos_promote_e2e import PROJECT, GithubServer, ReposStack
from tests.integration.test_repos_promote_e2e import TOKEN as REPOS_TOKEN
from tests.support.github_api import GithubEmulator
from tests.unit.core.test_reconcile_promote import BRANCH, SLUG, TOKEN, Env, env
from torca import prefect_io
from torca.codestore import CodeStoreError
from torca.config.schema import TorcaConfig
from torca.config.secrets import SecretValue
from torca.core.reconcile import reconcile_pass
from torca.model import ItemState
from torca.promote import BranchPusher, PromoteTarget
from torca.store import Store
from torca.testing.fake_notifier import FakeNotifier
from torca.testing.prefect_harness import PrefectServer, wait_until

__all__ = ["env"]  # keeps the imported fixture from looking unused

pytestmark = pytest.mark.chaos

Down = Literal["502", "refused"]
MODES: list[Down] = ["502", "refused"]
DOWN_PASSES = 5
"""Failed passes per outage: more than :data:`torca.core.outage.THRESHOLD` (3)."""

MAINTAINER = "alice"


class SwitchedGithub(GithubEmulator):
    """The emulator with a switch: while ``down`` is set every request fails that way."""

    down: Down | None = None

    def _handle(self, request: httpx.Request) -> httpx.Response:
        if self.down == "refused":
            raise httpx.ConnectError("[Errno 111] Connection refused", request=request)
        if self.down == "502":
            return httpx.Response(502, json={"message": "Server Error"})
        return super()._handle(request)


@pytest.fixture
def github_api() -> Iterator[SwitchedGithub]:
    """Replaces the plain emulator, also for the ``env`` fixture of the promote tests."""
    with respx.mock(assert_all_called=False) as router:
        yield SwitchedGithub(router)


# ------------------------------------------------------------------------------------ feeder


def _feeder_config(tmp_path: Path, token: Path) -> TorcaConfig:
    return TorcaConfig.model_validate(
        {
            "bridge": {"data_dir": str(tmp_path)},
            "trackers": {
                "issues": {
                    "type": "github_issues",
                    "token": f"file:{token}",
                    "repos": [SLUG],
                    "allowed_actors": [MAINTAINER],
                }
            },
            "publishers": {"github": {"type": "github"}},
            "projects": {"app": {"repo": SLUG, "publisher": "github"}},
        }
    )


@pytest.mark.parametrize("down", MODES)
def test_c3_feeder_no_lost_or_duplicate_import(
    down: Down, tmp_path: Path, github_api: SwitchedGithub, monkeypatch: pytest.MonkeyPatch
) -> None:
    token = tmp_path / "token"
    token.write_text(TOKEN + "\n")
    token.chmod(0o600)
    github_api.add_repo(SLUG)
    github_api.add_user("torca-bot", TOKEN)
    github_api.grant(SLUG, "torca-bot", "write")
    config = _feeder_config(tmp_path, token)
    notifier = FakeNotifier(tmp_path / "notices.json")
    monkeypatch.setattr(flow_module, "load_config", lambda: config)
    monkeypatch.setattr(
        flow_module,
        "feeds_for",
        lambda c: {
            "issues": TrackerFeed.build(GithubIssuesApi(token=f"file:{token}"), [MAINTAINER])
        },
    )
    monkeypatch.setattr("torca.notify.build_notifiers", lambda cfg: {"fake": notifier})
    store = Store.in_data_dir(str(tmp_path))

    def imported() -> list[str]:
        return sorted(t.external_ref or "" for t in store.list_tickets())

    before = github_api.add_issue(SLUG, "Before", "work", labels=["agent"], user=MAINTAINER)
    flow_module.github_issues.fn()
    assert len(imported()) == 1

    github_api.down = down
    during = github_api.add_issue(SLUG, "During", "work", labels=["agent"], user=MAINTAINER)
    for _ in range(DOWN_PASSES):
        flow_module.github_issues.fn()
    assert len(imported()) == 1  # nothing imported, nothing lost
    assert [n.kind for n in notifier.sent()] == ["feeder_down"]

    github_api.down = None
    for _ in range(3):
        flow_module.github_issues.fn()

    assert imported() == [f"gh:{SLUG}#{before}", f"gh:{SLUG}#{during}"]
    assert [n.kind for n in notifier.sent()] == ["feeder_down", "resumed"]


# ----------------------------------------------------------------------------------- promote


class SwitchedPusher:
    """The test's pusher, refusing the connection while GitHub refuses it (a 502 is API only)."""

    def __init__(self, inner: BranchPusher, github: SwitchedGithub) -> None:
        self.inner = inner
        self.github = github
        self.pushes = 0

    def push_branch(
        self, name: str, url: str, branch: str, token: SecretValue | None, *, branch_prefix: str
    ) -> str:
        if self.github.down == "refused":
            raise CodeStoreError(
                "git push failed: unable to access 'https://github.com/': Failed to connect"
                " to github.com port 443: Connection refused"
            )
        self.pushes += 1
        return self.inner.push_branch(name, url, branch, token, branch_prefix=branch_prefix)


def _pulls(github: GithubEmulator) -> list[dict[str, Any]]:
    resp = httpx.get(
        f"{github.base_url}/repos/{SLUG}/pulls",
        params={"state": "all"},
        headers={"Authorization": f"Bearer {TOKEN}"},
    )
    assert resp.status_code == 200, resp.text
    pulls: list[dict[str, Any]] = resp.json()
    return pulls


@pytest.mark.parametrize("down", MODES)
def test_c3_promote_once_after_recovery(down: Down, env: Env) -> None:
    assert isinstance(env.github, SwitchedGithub)
    github = env.github
    github.down = down
    # The job finished during the outage: its result waits in torca repos.
    ticket = env.ticket()
    env.result_branch("app", BRANCH)

    def target(project: str) -> PromoteTarget:
        found = env.target(project)
        return replace(found, pusher=SwitchedPusher(found.pusher, github))

    notifier = FakeNotifier(env.tmp / "notices.json")
    deps = replace(env.deps(), promote_target=target, notifiers={"fake": notifier})

    def one_pass() -> None:
        env.clock[0] += timedelta(seconds=30)
        reconcile_pass(deps)

    for _ in range(DOWN_PASSES):
        one_pass()
    stored = env.get(ticket)
    assert stored.state is ItemState.IN_REVIEW
    assert stored.pr_url is None
    assert env.promoted() == []
    assert [n.kind for n in notifier.sent()] == ["forge_down"]

    github.down = None
    for _ in range(3):
        one_pass()

    pulls = _pulls(github)
    assert [p["head"]["ref"] for p in pulls] == [BRANCH], pulls
    promoted = env.promoted()
    assert len(promoted) == 1, promoted
    assert promoted[0]["mode"] == "on_pass"
    assert env.get(ticket).pr_url == promoted[0]["pr_url"] == pulls[0]["html_url"]
    assert [n.kind for n in notifier.sent()] == ["forge_down", "resumed"]


# -------------------------------------------------------------------------------------- jobs


class SwitchedServer(GithubServer):
    """The e2e test's GitHub over HTTP, with :class:`SwitchedGithub` behind it."""

    def __init__(self) -> None:
        super().__init__()
        self.router = respx.Router(assert_all_called=False)
        self.api = SwitchedGithub(self.router, base_url=self.url)


class C3Stack(ReposStack):
    """The torca repos e2e stack plus a ``command`` channel that logs each notice kind."""

    def __init__(self, server: PrefectServer, root: Path, github: GithubServer) -> None:
        super().__init__(server, root, github)
        self.notices_path = root / "notices.log"

    def write_config(self) -> None:
        super().write_config()
        data: dict[str, Any] = tomllib.loads(self.config.read_text(encoding="utf-8"))
        data["notify"] = {
            "channels": {
                "log": {
                    "type": "command",
                    "argv": [
                        "/bin/sh",
                        "-c",
                        f'printf "%s\\n" "$TORCA_NOTIFY_KIND" >> "{self.notices_path}"',
                    ],
                }
            }
        }
        self.config.write_text(tomli_w.dumps(data), encoding="utf-8")

    def notices(self) -> list[str]:
        if not self.notices_path.exists():
            return []
        return [ln for ln in self.notices_path.read_text().splitlines() if ln]

    def pulls(self) -> list[dict[str, Any]]:
        resp = httpx.get(
            f"{self.github.url}/repos/{SLUG}/pulls",
            params={"state": "all"},
            headers={"Authorization": f"Bearer {REPOS_TOKEN}"},
        )
        assert resp.status_code == 200, resp.text
        pulls: list[dict[str, Any]] = resp.json()
        return pulls


@pytest.fixture
def repos_stack(
    prefect_server: PrefectServer, prefect_api_env: None, tmp_path: Path
) -> Iterator[C3Stack]:
    """A :class:`C3Stack`, not started, and its switched GitHub."""
    with SwitchedServer() as github:
        stack = C3Stack(prefect_server, tmp_path, github)
        prefect_io.configure(
            prefect_server.api_url,
            tmp_path / "prefect-client",
            state_dir=tmp_path / "client-state",
        )
        try:
            yield stack
        finally:
            stack.stop()
            prefect_io.reset()


@pytest.mark.skipif(sys.platform != "linux", reason="process workers, Linux only (as the e2e)")
@pytest.mark.timeout(900)
def test_c3_jobs_continue(repos_stack: C3Stack) -> None:
    stack = repos_stack
    stack.start()
    github = stack.github.api
    assert isinstance(github, SwitchedGithub)
    github.down = "502"

    tickets = [stack.add(f"job {n} during the outage", PROJECT) for n in (1, 2)]
    stack.wait_state(tickets, "in_review")

    # The jobs ran as usual: one run and one attempt each, results waiting in torca repos.
    for ticket in tickets:
        shown = stack.show(ticket)
        assert (shown["runs"], shown["attempts"], shown["infra_failures"]) == (1, 1, 0), shown
        assert shown["branch"], shown
        assert not shown.get("pr_url"), shown
        assert len(stack.job_runs(ticket)) == 1
    wait_until(
        lambda: "forge_down" in stack.notices(), 120, interval=1.0, what="the forge_down notice"
    )

    github.down = None
    for ticket in tickets:
        stack.wait_for(ticket, lambda t: bool(t.get("pr_url")), "the promote after the outage")
    wait_until(lambda: "resumed" in stack.notices(), 60, interval=1.0, what="the resumed notice")

    heads = sorted(p["head"]["ref"] for p in stack.pulls())
    assert heads == sorted(stack.show(t)["branch"] for t in tickets), heads
    for ticket in tickets:
        shown = stack.show(ticket)
        assert len(shown["promotions"]) == 1, shown["promotions"]
        assert shown["runs"] == 1, shown
    assert stack.notices().count("forge_down") == 1, stack.notices()
    assert stack.notices().count("resumed") == 1, stack.notices()
