"""``retry_on_next`` (R29): after a counted failure the next run starts at the next tier step."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from tests.unit.core.test_report import _config, _env, _key, _result
from torca.config.schema import TorcaConfig
from torca.core.intake import first_step
from torca.model import Outcome


def _tiers(retry_on_next: bool = True) -> TorcaConfig:
    return _config(
        defaults={"tier": "high"},
        retry={"task_attempts": 3},
        runners={
            "claude": {"type": "claude_agent"},
            "other": {"type": "fake"},
            "third": {"type": "fake"},
        },
        tiers={
            "high": {
                "describe": "Hard",
                "chain": [
                    {"runner": "claude", "model": "big"},
                    {"runner": "other", "model": "medium"},
                    {"runner": "third", "model": "small"},
                ],
                "retry_on_next": retry_on_next,
            }
        },
    )


def _runner(env: Any, run: int) -> str:
    found = env.io.run_by_key(_key(run))
    assert found is not None
    return str(found.parameters["spec"]["runner"]["name"])


def _submitted(env: Any, run: int) -> dict[str, Any]:
    events = env.store.list_events(1)
    (event,) = [e for e in events if e.type == "job.submitted" and e.job_key == _key(run)]
    return dict(event.data)


def test_retry_on_next_starts_after_failed_step(tmp_path: Path) -> None:
    env = _env(tmp_path, _tiers())
    assert _runner(env, 1) == "claude"

    out = env.report(_result(Outcome.TASK_FAILED, detail="tests failed"))
    assert out.next_job_key == _key(2)
    assert _runner(env, 2) == "other"
    data = _submitted(env, 2)
    assert (data["failed_step"], data["tier_step"], data["tier"]) == (0, 1, "high")
    assert data["runner"] == "other"
    # Intake reads the recorded step: a new run of the ticket starts after it.
    assert first_step(env.store.list_events(1), 3) == 1

    env.report(_result(Outcome.TASK_FAILED, run=2, detail="tests failed"))
    assert _runner(env, 3) == "third"
    assert _submitted(env, 3)["failed_step"] == 1


def test_retry_without_flag_keeps_first_step(tmp_path: Path) -> None:
    env = _env(tmp_path, _tiers(retry_on_next=False))
    env.report(_result(Outcome.TASK_FAILED, detail="tests failed"))
    assert _runner(env, 2) == "claude"
    assert "failed_step" not in _submitted(env, 2)
    assert first_step(env.store.list_events(1), 3) == 0


def test_infra_failure_keeps_order(tmp_path: Path) -> None:
    env = _env(tmp_path, _tiers())
    env.report(_result(Outcome.INFRA_FAILURE, detail="clone failed"))
    assert _runner(env, 2) == "claude"
    data = _submitted(env, 2)
    assert data["tier_step"] == 0
    assert "failed_step" not in data

    # After a counted failure moved the ticket to step 1, an infra failure keeps it there.
    env.report(_result(Outcome.TASK_FAILED, run=2, detail="tests failed"))
    assert _runner(env, 3) == "other"
    env.report(_result(Outcome.INFRA_FAILURE, run=3, detail="clone failed"))
    assert _runner(env, 4) == "other"
    assert "failed_step" not in _submitted(env, 4)


def test_failure_on_last_step_starts_the_chain_again(tmp_path: Path) -> None:
    env = _env(tmp_path, _tiers())
    env.store.append_event(
        "job.submitted", dedup_key="seed", job_key=_key(1), ticket_id=1, data={"tier_step": 2}
    )
    env.report(_result(Outcome.TASK_FAILED, detail="tests failed"))
    assert _runner(env, 2) == "claude"
    assert _submitted(env, 2)["failed_step"] == 2
    assert first_step(env.store.list_events(1), 3) == 0


def test_retry_on_next_into_a_downgrade_step_comments_once(tmp_path: Path) -> None:
    """A counted failure on the tier's last own step moves the next run to a downgrade step; the
    report pass says so on the ticket, as intake does (R29: no silent downgrade)."""
    cfg = _tiers()
    high = cfg.tiers["high"].model_copy(
        update={"chain": cfg.tiers["high"].chain[:2], "allow_downgrade": True}
    )
    light = high.model_copy(
        update={
            "describe": "Easy",
            "chain": cfg.tiers["high"].chain[2:],
            "allow_downgrade": False,
            "retry_on_next": False,
        }
    )
    cfg = cfg.model_copy(update={"tiers": {"high": high, "light": light}})
    env = _env(tmp_path, cfg)

    def downgrade_comments() -> list[str]:
        events = env.store.ticket_events(1)
        return [e.body for e in events if e.kind == "comment" and e.body.startswith("ran on tier")]

    env.report(_result(Outcome.TASK_FAILED, detail="tests failed"))
    assert _runner(env, 2) == "other"
    assert downgrade_comments() == []

    env.report(_result(Outcome.TASK_FAILED, run=2, detail="tests failed"))
    assert _runner(env, 3) == "third"
    assert (_submitted(env, 3)["tier"], _submitted(env, 3)["tier_step"]) == ("light", 2)
    (body,) = downgrade_comments()
    assert body.startswith("ran on tier light: run 2 failed on tier step 1")
    assert "instead of tier high" in body
