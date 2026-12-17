"""Send a notice to every configured channel, once per cooldown (SPEC §5.4, §6.2 ``[notify]``).

:func:`notify` checks the kind against the fixed list (:data:`NOTICE_KINDS`), asks ``dedup``
whether the ``dedup_key`` is inside its cooldown, redacts the text and offers the notice to every
channel. A channel that raises or returns False is logged and skipped; nothing is raised for a
delivery failure. The key is marked only when at least one channel delivered, so a notice nobody
received is tried again on the next occasion.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from datetime import datetime, timedelta
from typing import Protocol, get_args

from torca import plugins
from torca.config.schema import NotifyConfig
from torca.plugins import Notification, Notifier
from torca.redact import redact

__all__ = ["NOTICE_KINDS", "Dedup", "UnknownNoticeKind", "build_notifiers", "notify"]

NOTICE_KINDS: tuple[str, ...] = get_args(Notification.model_fields["kind"].annotation)
"""The fixed list of notices: the values of ``Notification.kind`` (one source)."""

_log = logging.getLogger(__name__)


class UnknownNoticeKind(ValueError):
    """The notice is not one of :data:`NOTICE_KINDS`."""


class Dedup(Protocol):
    """What :func:`notify` needs from the Bridge store."""

    def should_notify(self, dedup_key: str, cooldown: timedelta, now: datetime) -> bool: ...

    def mark_notified(self, dedup_key: str, now: datetime) -> None: ...


def build_notifiers(cfg: NotifyConfig) -> dict[str, Notifier]:
    """One notifier per ``[notify.channels.<name>]``.

    A plug-in with a ``Config`` model gets its validated table as ``config=``; others get no
    argument.
    """
    out: dict[str, Notifier] = {}
    for name, ch in cfg.channels.items():
        cls = plugins.load("notifier", ch.type)
        config = ch.plugin_config
        out[name] = cls(config=config) if config is not None else cls()  # type: ignore[assignment]
    return out


def notify(
    n: Notification,
    cfg: NotifyConfig,
    dedup: Dedup,
    now: datetime,
    *,
    notifiers: Mapping[str, Notifier] | None = None,
) -> dict[str, bool]:
    """Deliver ``n`` and return ``{channel: delivered}``; empty when held back by the cooldown.

    Raises :class:`UnknownNoticeKind` for a kind outside :data:`NOTICE_KINDS`. ``notifiers``
    replaces the channels built from ``cfg`` (tests, or a caller that keeps them).
    """
    if n.kind not in NOTICE_KINDS:
        raise UnknownNoticeKind(f"unknown notice kind {n.kind!r}; known: {', '.join(NOTICE_KINDS)}")
    if not dedup.should_notify(n.dedup_key, timedelta(seconds=cfg.cooldown), now):
        return {}
    clean = n.model_copy(
        update={
            "title": redact(n.title),
            "body_md": redact(n.body_md),
            "links": {k: redact(v) for k, v in n.links.items()},
            "facts": {k: redact(v) for k, v in n.facts.items()},
        }
    )
    try:
        channels = dict(notifiers) if notifiers is not None else build_notifiers(cfg)
    except Exception as exc:
        _log.warning("cannot build notification channels: %s", redact(str(exc)))
        return {}
    results: dict[str, bool] = {}
    for name, channel in channels.items():
        try:
            results[name] = bool(channel.send(clean))
        except Exception as exc:
            _log.warning("notification channel %s failed: %s", name, redact(type(exc).__name__))
            results[name] = False
        if not results[name]:
            _log.warning("notification channel %s did not deliver %s", name, n.kind)
    if any(results.values()):
        dedup.mark_notified(n.dedup_key, now)
    return results
