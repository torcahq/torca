"""``plan()`` tier fallback at hand-out (R29): the first step that can start now is taken."""

from __future__ import annotations

from dataclasses import replace
from pathlib import Path
from typing import Any, cast

from tests.unit.test_plan import INTERVAL, NOW, cand, host, pause
from tests.unit.test_resolve_chains import make_cfg, make_item
from torca.config.resolve import resolve_job
from torca.config.schema import TorcaConfig
from torca.contracts.hostreport import HostReport, RunningJob
from torca.contracts.parts import ItemRef
from torca.core.intake import IntakeDeps, _candidates, intake_pass, step_specs
from torca.plan import Candidate, Plan, PlanInputs, plan
from torca.prefect_io import JOB_DEPLOYMENT
from torca.store import DB_NAME, Store
from torca.testing.fake_prefect_io import FakePrefectIO
from torca.trackers.tickets import TicketsTracker

INST = "inst"


def inputs(candidates: list[Candidate], *, hosts: list[HostReport], **kw: Any) -> PlanInputs:
    return PlanInputs(
        candidates=candidates,
        unmatched=[],
        pauses=kw.pop("pauses", []),
        unstarted_by_route={},
        host_reports=hosts,
        now=NOW,
        lookahead=kw.pop("lookahead", 0),
        max_claims_per_pass=100,
        report_interval_s=INTERVAL,
        **kw,
    )


def run(candidates: list[Candidate], hosts: list[HostReport], **kw: Any) -> Plan:
    return plan(inputs(candidates, hosts=hosts, **kw))


def chain(id_: str, *runners: str, downgrade: tuple[bool, ...] = (), **kw: Any) -> Candidate:
    """A candidate whose steps run on ``runners`` in order (same job, another runner each)."""
    base = cand(id_, runner=runners[0], **kw)
    specs = [
        base.spec.model_copy(update={"runner": base.spec.runner.model_copy(update={"name": r})})
        for r in runners
    ]
    tiers = ["high" if not d else "light" for d in (downgrade or (False,) * len(runners))]
    return Candidate(
        base.item,
        specs[0],
        specs,
        tiers,
        downgrade or (False,) * len(runners),
    )


def runner_of(c: Candidate) -> str:
    return c.spec.runner.name


def test_fallback_when_first_step_paused() -> None:
    c = chain("1", "claude", "codex")
    hosts = [host("h1", runners={"claude": True}), host("h2", runners={"codex": True})]
    got = run([c], hosts, pauses=[pause("runner:claude")])
    (picked,) = got.selected
    assert (runner_of(picked), picked.step, picked.tier) == ("codex", 1, "high")
    assert picked.skipped.startswith("claude: paused: runner:claude")
    assert got.waiting == {}


def test_fallback_when_first_step_account_paused() -> None:
    c = chain("1", "claude", "codex")
    c = Candidate(
        c.item,
        c.spec,
        [
            s.model_copy(
                update={"runner": s.runner.model_copy(update={"provider": p, "account": "main"})}
            )
            for s, p in zip(c.steps, ("anthropic", "openai"), strict=True)
        ],
        c.tiers,
        c.downgrade,
    )
    hosts = [host("h1", runners={"claude": True, "codex": True})]
    got = run([c], hosts, pauses=[pause("account:anthropic/main")])
    assert [runner_of(s) for s in got.selected] == ["codex"]


def test_fallback_when_no_machine() -> None:
    # claude's only host is full and the look-ahead is used by a run waiting in its queue.
    c = chain("1", "claude", "codex")
    hosts = [
        host("h1", runners={"claude": True}, limit=1, used=1),
        host("h2", runners={"codex": True}, limit=1),
    ]
    got = run([c], hosts, lookahead=1, unstarted_by_queue={("default", "claude"): 1})
    assert [runner_of(s) for s in got.selected] == ["codex"]
    assert got.selected[0].skipped == "claude: no free machine for runner claude on route default"


def test_no_fallback_inside_a_run() -> None:
    """A running job is never moved: plan only hands out ready candidates, and a run that is
    already on a host only takes up its slot."""
    running = host("h1", runners={"claude": True}, limit=1, used=1)
    running = running.model_copy(
        update={"running": [RunningJob(job_key="torca:inst:tickets:9:r1", phase="agent_running")]}
    )
    hosts = [running, host("h2", runners={"codex": True}, limit=1)]
    got = run([chain("1", "claude", "codex")], hosts, lookahead=0)
    assert [runner_of(s) for s in got.selected] == ["codex"]
    # The job of ticket 9 is not a candidate: nothing about it is planned or moved.
    assert all(s.item.ref.id != "9" for s in got.selected)
    assert "9" not in {r.id for r in got.waiting}


def _tier_candidate(**high: Any) -> Candidate:
    """Ticket 42 of ``make_cfg`` with tier ``high`` = [claude]; ``standard`` = [claude] and
    ``low`` = [other] follow it with ``allow_downgrade``."""
    cfg = make_cfg(high={"chain": [{"runner": "claude", "model": "big"}], **high})
    item = make_item()
    spec = resolve_job(item, "app", cfg, 1, INST)
    specs, tiers, downgrade = step_specs(item, "app", cfg, spec)
    return Candidate(item, spec, specs, tiers, downgrade)


def test_no_downgrade_by_default() -> None:
    c = _tier_candidate()
    assert [s.runner.name for s in c.steps] == ["claude"]
    hosts = [host("h1", runners={"claude": True, "other": True})]
    got = run([c], hosts, pauses=[pause("runner:claude")])
    assert got.selected == []
    assert got.waiting[c.item.ref] == "paused: runner:claude until resumed"


def test_downgrade_when_allowed() -> None:
    c = _tier_candidate(allow_downgrade=True)
    assert list(zip(c.tiers, c.downgrade, strict=True)) == [
        ("high", False),
        ("standard", True),
        ("low", True),
    ]
    hosts = [host("h1", runners={"claude": True, "other": True})]
    # While an own step can start, no downgrade step is taken.
    (picked,) = run([c], hosts).selected
    assert (picked.step, picked.downgraded) == (0, False)

    (picked,) = run([c], hosts, pauses=[pause("runner:claude")]).selected
    assert (picked.spec.runner.name, picked.spec.runner.model) == ("other", "small")
    assert (picked.tier, picked.downgraded) == ("low", True)
    assert picked.skipped.startswith("claude: paused: runner:claude")


def test_downgrade_step_taken_last() -> None:
    c = chain("1", "claude", "codex", "gemini", downgrade=(False, False, True))
    hosts = [host("h1", runners={"gemini": True})]
    got = run([c], hosts)
    (picked,) = got.selected
    assert (runner_of(picked), picked.downgraded, picked.tier) == ("gemini", True, "light")
    assert picked.skipped == (
        "claude: runner claude logged out on every host for route default; "
        "codex: runner codex logged out on every host for route default"
    )


def test_waiting_reason_lists_steps() -> None:
    c = chain("1", "claude", "codex")
    hosts = [host("h1", runners={"claude": True})]
    got = run([c], hosts, pauses=[pause("runner:claude")])
    assert got.selected == []
    assert got.waiting[c.item.ref] == (
        "claude: paused: runner:claude until resumed; "
        "codex: runner codex logged out on every host for route default"
    )


def test_single_step_reason_unchanged() -> None:
    c = cand("1")
    got = run([c], [host("h1")], pauses=[pause("runner:claude")])
    assert got.waiting[c.item.ref] == "paused: runner:claude until resumed"


def test_first_step_skips_earlier_steps() -> None:
    base = chain("1", "claude", "codex")
    c = Candidate(base.item, base.spec, base.steps, base.tiers, base.downgrade, first_step=1)
    hosts = [host("h1", runners={"claude": True, "codex": True})]
    (picked,) = run([c], hosts).selected
    assert (runner_of(picked), picked.step) == ("codex", 1)


def test_two_tickets_share_the_free_machine_of_the_second_step() -> None:
    a, b = chain("1", "claude", "codex"), chain("2", "claude", "codex", age_min=1)
    hosts = [host("h1", runners={"codex": True}, limit=1)]
    got = run([a, b], hosts, lookahead=0)
    assert [s.item.ref.id for s in got.selected] == ["1"]
    assert got.waiting[b.item.ref].endswith("codex: look-ahead full")


# ------------------------------------------------------------------------- intake: events, comment


def _intake_env(tmp_path: Path, pauses: list[str]) -> tuple[Store, FakePrefectIO, IntakeDeps]:
    cfg = TorcaConfig.model_validate(
        {
            "bridge": {"installation": INST},
            "publishers": {"github": {"type": "github"}},
            "projects": {
                "api": {"repo": "https://example.org/example-org/app.git", "publisher": "github"}
            },
            "defaults": {"tier": "high"},
            "runners": {"alpha": {"type": "fake"}, "beta": {"type": "fake"}},
            "tiers": {
                "high": {
                    "describe": "Hard",
                    "chain": [{"runner": "alpha", "model": "big"}],
                    "allow_downgrade": True,
                },
                "light": {"describe": "Easy", "chain": [{"runner": "beta", "model": "small"}]},
            },
        }
    )
    store = Store(tmp_path / DB_NAME, clock=lambda: NOW)
    io = FakePrefectIO(installation=INST, clock=lambda: NOW)
    io.add_deployment(JOB_DEPLOYMENT)
    io.publish_host_report(host("h1", runners={"alpha": True, "beta": True}))
    io.update_pauses(lambda env: env.model_copy(update={"pauses": [pause(s) for s in pauses]}))
    deps = IntakeDeps(
        config=cfg,
        tracker=TicketsTracker(store=store),
        prefect=io,
        store=store,
        clock=lambda: NOW,
    )
    return store, io, deps


def test_intake_submits_the_chosen_step_and_comments_on_a_downgrade(tmp_path: Path) -> None:
    store, io, deps = _intake_env(tmp_path, ["runner:alpha"])
    ticket = store.add_ticket(project="api", title="Fix it", created_by="cli:tester")[0]

    got = intake_pass(deps)

    (picked,) = got.selected
    run = io.run_by_key(picked.spec.job_key)
    assert run is not None
    spec: Any = run.parameters["spec"]
    assert spec["runner"]["name"] == "beta"
    (submitted,) = [e for e in store.list_events(ticket.id) if e.type == "job.submitted"]
    assert {k: submitted.data[k] for k in ("tier", "tier_step", "runner")} == {
        "tier": "light",
        "tier_step": 1,
        "runner": "beta",
    }
    comments = [e.body for e in store.ticket_events(ticket.id) if e.kind == "comment"]
    assert len(comments) == 1
    assert comments[0].startswith("ran on tier light: alpha: paused: runner:alpha")


def test_intake_event_on_first_step(tmp_path: Path) -> None:
    store, _, deps = _intake_env(tmp_path, [])
    ticket = store.add_ticket(project="api", title="Fix it", created_by="cli:tester")[0]
    intake_pass(deps)
    (submitted,) = [e for e in store.list_events(ticket.id) if e.type == "job.submitted"]
    assert (submitted.data["tier"], submitted.data["tier_step"]) == ("high", 0)
    assert not [e for e in store.ticket_events(ticket.id) if e.kind == "comment"]


def test_first_step_only_from_torca_tickets(tmp_path: Path) -> None:
    """A recorded ``failed_step`` belongs to a torca ticket: another tracker's item with the same
    number starts at the first step."""
    store, io, _ = _intake_env(tmp_path, [])
    cfg = make_cfg()
    ticket = store.add_ticket(project="app", title="Fix it", created_by="cli:tester")[0]
    store.append_event(
        "job.submitted", dedup_key="seed", job_key="k", ticket_id=ticket.id, data={"failed_step": 0}
    )
    deps = IntakeDeps(config=cfg, tracker=TicketsTracker(store=store), prefect=io, store=store)
    own = make_item().model_copy(update={"ref": ItemRef(tracker="tickets", id=str(ticket.id))})
    other = make_item().model_copy(update={"ref": ItemRef(tracker="github", id=str(ticket.id))})

    (c,), _, _ = _candidates([own], cfg, INST, deps)
    assert c.first_step == 1
    github = replace(deps, tracker=cast(Any, object()))
    (c,), _, _ = _candidates([other], cfg, INST, github)
    assert c.first_step == 0
