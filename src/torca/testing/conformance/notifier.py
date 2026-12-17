# ruff: noqa: S101 - a test suite: its checks are assert statements
"""The contract every notification channel keeps (SPEC §5.4), as a pytest suite.

A broken channel never fails a flow, and what a channel sends is redacted. To check your own
channel, subclass :class:`NotifierConformance` in a test module, give the class a name pytest
collects, and set the three hooks. ``pytest`` must be installed; torca does not depend on it.

.. code-block:: python

    import pytest

    from torca.testing.conformance.notifier import NotifierConformance


    class TestMyNotifier(NotifierConformance):
        @pytest.fixture(autouse=True)
        def _endpoint(self):
            self.server = FakeEndpoint()  # yours: listens on 127.0.0.1
            yield
            self.server.close()

        def make_notifier(self):
            return MyNotifier(url=self.server.url, timeout_s=1)

        def make_failing_notifier(self):
            url = self.server.url_for(self.failure)  # "refused", "http_500" or "timeout"
            return MyNotifier(url=url, timeout_s=1)

        def delivered(self):
            return self.server.requests

The hooks take no arguments: use an autouse fixture, as above, for anything they need.

``make_failing_notifier`` is called once for each value of :data:`FAILURES`, with
:attr:`NotifierConformance.failure` set to it, so that the fake endpoint can refuse the connection,
answer with a server error or not answer at all. A channel that has no such thing uses its closest
equivalent (a command that cannot start, exits non-zero or hangs).

``delivered`` returns one dict per message the endpoint received, in any shape. The suite searches
every string in it (nested dicts and lists too), so decode what the wire format encodes (base64,
quoted-printable, percent escapes) before returning it.
"""

from __future__ import annotations

import threading
from collections.abc import Iterator, Mapping
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from torca.config.schema import NotifyConfig
from torca.notify import notify
from torca.plugins import CheckResult, Notification, Notifier
from torca.redact import REDACTED

__all__ = ["FAILURES", "MAX_SEND_S", "NotifierConformance"]

FAILURES: tuple[str, ...] = ("refused", "http_500", "timeout")
"""The ways an endpoint fails."""

MAX_SEND_S = 10.0
"""The longest a call may take, retries included."""

_TITLE = "conformance title 7f3a"
_BODY = "conformance body 9c1e"


class _NoCooldown:
    """A ``Dedup`` that holds nothing back."""

    def should_notify(self, dedup_key: str, cooldown: timedelta, now: datetime) -> bool:
        return True

    def mark_notified(self, dedup_key: str, now: datetime) -> None:
        pass


def _notice(body: str = _BODY) -> Notification:
    return Notification(
        kind="blocked", severity="warning", title=_TITLE, body_md=body, dedup_key="conformance"
    )


def _strings(value: object) -> Iterator[str]:
    if isinstance(value, str):
        yield value
    elif isinstance(value, bytes):
        yield value.decode(errors="replace")
    elif isinstance(value, Mapping):
        for key, item in value.items():
            yield from _strings(key)
            yield from _strings(item)
    elif isinstance(value, list | tuple):
        for item in value:
            yield from _strings(item)


def _bounded(method: str, *args: object, notifier: Notifier) -> object:
    """Call ``notifier.<method>``; fail if it raises or takes longer than :data:`MAX_SEND_S`.

    The call runs in a daemon thread, so that one that hangs fails the test instead of stopping it.
    """
    results: list[object] = []
    errors: list[BaseException] = []

    def call() -> None:
        try:
            results.append(getattr(notifier, method)(*args))
        except BaseException as exc:
            errors.append(exc)

    thread = threading.Thread(target=call, daemon=True)
    thread.start()
    thread.join(MAX_SEND_S)
    assert not thread.is_alive(), f"{method}() took longer than {MAX_SEND_S:g} s"
    if errors:
        raise AssertionError(f"{method}() raised {type(errors[0]).__name__}") from errors[0]
    return results[0]


class NotifierConformance:
    """Subclass, name the subclass ``Test…`` and set the hooks (see the module docstring)."""

    failure: str = FAILURES[0]
    """Which of :data:`FAILURES` ``make_failing_notifier`` is asked for."""

    # ----------------------------------------------------------------------------------- hooks

    def make_notifier(self) -> Notifier:
        """A channel that delivers to the fake endpoint."""
        raise NotImplementedError

    def make_failing_notifier(self) -> Notifier:
        """A channel whose endpoint fails in the way :attr:`failure` names."""
        raise NotImplementedError

    def delivered(self) -> list[dict[str, Any]]:
        """What the fake endpoint received, one dict per message."""
        raise NotImplementedError

    # ----------------------------------------------------------------------------------- tests

    def test_send_delivers_title_and_body(self) -> None:
        assert _bounded("send", _notice(), notifier=self.make_notifier()) is True
        got = self.delivered()
        assert len(got) == 1, f"expected one message at the endpoint, got {len(got)}"
        text = "\n".join(_strings(got))
        assert _TITLE in text, "the title did not reach the endpoint"
        assert _BODY in text, "the body did not reach the endpoint"

    @pytest.mark.parametrize("failure", FAILURES)
    def test_failing_endpoint_returns_false(self, failure: str) -> None:
        self.failure = failure
        notifier = self.make_failing_notifier()
        assert _bounded("send", _notice(), notifier=notifier) is False

    def test_secret_in_body_does_not_reach_endpoint(self) -> None:
        secret = "ghp_" + "FAKE" + "0" * 32  # built here so that no scanner matches the source
        results = notify(
            _notice(f"{_BODY} {secret}"),
            NotifyConfig(),
            _NoCooldown(),
            datetime.now(UTC),
            notifiers={"conformance": self.make_notifier()},
        )
        assert results == {"conformance": True}
        text = "\n".join(_strings(self.delivered()))
        assert secret not in text, "the secret reached the endpoint"
        assert REDACTED in text, "the redacted body did not reach the endpoint"

    def test_healthcheck_returns_check_result(self) -> None:
        result = _bounded("healthcheck", notifier=self.make_notifier())
        assert isinstance(result, CheckResult)

    @pytest.mark.parametrize("failure", FAILURES)
    def test_healthcheck_of_failing_channel_does_not_raise(self, failure: str) -> None:
        self.failure = failure
        result = _bounded("healthcheck", notifier=self.make_failing_notifier())
        assert isinstance(result, CheckResult)
