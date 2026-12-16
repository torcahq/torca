from datetime import UTC, datetime, timedelta

import pytest
from pydantic import ValidationError

from torca.config.schema import NotifyConfig
from torca.notify import NOTICE_KINDS, UnknownNoticeKind, notify
from torca.plugins import CheckResult, Notification
from torca.redact import REDACTED

T0 = datetime(2026, 1, 1, tzinfo=UTC)
CFG = NotifyConfig()


class MemDedup:
    def __init__(self) -> None:
        self.last: dict[str, datetime] = {}

    def should_notify(self, dedup_key: str, cooldown: float, now: datetime) -> bool:
        last = self.last.get(dedup_key)
        return last is None or now - last >= timedelta(seconds=cooldown)

    def mark_notified(self, dedup_key: str, now: datetime) -> None:
        self.last[dedup_key] = now


class Chan:
    def __init__(self, ok: bool = True, raises: bool = False) -> None:
        self.ok, self.raises = ok, raises
        self.got: list[Notification] = []

    def send(self, n: Notification) -> bool:
        if self.raises:
            raise RuntimeError("boom")
        self.got.append(n)
        return self.ok

    def healthcheck(self) -> CheckResult:
        return CheckResult(ok=True)


def mk(kind: str = "quota_pause", key: str = "k", body: str = "b") -> Notification:
    return Notification.model_validate(
        {"kind": kind, "severity": "warning", "title": "t", "body_md": body, "dedup_key": key}
    )


def test_cooldown_dedup() -> None:
    dedup, ch = MemDedup(), Chan()
    assert notify(mk(), CFG, dedup, T0, notifiers={"a": ch}) == {"a": True}
    assert notify(mk(), CFG, dedup, T0 + timedelta(minutes=29), notifiers={"a": ch}) == {}
    assert len(ch.got) == 1
    assert notify(mk(key="other"), CFG, dedup, T0 + timedelta(minutes=1), notifiers={"a": ch})
    assert notify(mk(), CFG, dedup, T0 + timedelta(minutes=30), notifiers={"a": ch}) == {"a": True}
    assert len(ch.got) == 3


def test_cooldown_from_config() -> None:
    dedup, ch = MemDedup(), Chan()
    cfg = NotifyConfig(cooldown=60)
    notify(mk(), cfg, dedup, T0, notifiers={"a": ch})
    assert notify(mk(), cfg, dedup, T0 + timedelta(seconds=61), notifiers={"a": ch})


def test_channel_failure_continues() -> None:
    dedup, good = MemDedup(), Chan()
    res = notify(
        mk(),
        CFG,
        dedup,
        T0,
        notifiers={"bad": Chan(raises=True), "false": Chan(ok=False), "good": good},
    )
    assert res == {"bad": False, "false": False, "good": True}
    assert len(good.got) == 1


def test_all_channels_failing_is_not_marked() -> None:
    dedup = MemDedup()
    assert notify(mk(), CFG, dedup, T0, notifiers={"x": Chan(ok=False)}) == {"x": False}
    assert dedup.last == {}


def test_body_redacted() -> None:
    ch = Chan()
    token = "ghp_" + "FAKE" + "7" * 32
    notify(mk(body=f"token {token}"), CFG, MemDedup(), T0, notifiers={"a": ch})
    assert token not in ch.got[0].body_md
    assert REDACTED in ch.got[0].body_md


def test_unknown_kind_rejected() -> None:
    ch = Chan()
    with pytest.raises(ValidationError):
        mk(kind="nonsense")
    with pytest.raises(UnknownNoticeKind):  # valid model, but not in the fixed list
        notify(mk(kind="blocked"), CFG, MemDedup(), T0, notifiers={"a": ch})
    assert ch.got == []


@pytest.mark.parametrize("kind", NOTICE_KINDS)
def test_every_kind_accepted(kind: str) -> None:
    assert notify(mk(kind=kind), CFG, MemDedup(), T0, notifiers={"a": Chan()}) == {"a": True}


def test_channels_built_from_config(capsys: pytest.CaptureFixture[str]) -> None:
    cfg = NotifyConfig.model_validate({"channels": {"out": {"type": "stdout"}}})
    assert notify(mk(), cfg, MemDedup(), T0) == {"out": True}
    assert "quota_pause" in capsys.readouterr().out
