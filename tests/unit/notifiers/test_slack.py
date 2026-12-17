"""The ``slack`` notification channel."""

import json
import logging
from typing import Any

import httpx
import pytest
import respx
from pydantic import ValidationError

from torca import plugins
from torca.notifiers.slack import SlackNotifier, payload
from torca.plugins import Notification, SecretResolver

_SECRET = "FAKEwebhooktoken0000"  # noqa: S105 - a fake value
_URL = f"https://hooks.example.org/services/T000/B000/{_SECRET}"


def _notice(**changes: Any) -> Notification:
    fields: dict[str, Any] = {
        "kind": "blocked",
        "severity": "warning",
        "title": "Ticket 7 is blocked",
        "body_md": "Tests fail in `example-org/app`.",
        "dedup_key": "blocked:7",
    }
    return Notification(**(fields | changes))


class _Clock:
    """Time that moves only when the notifier sleeps."""

    def __init__(self) -> None:
        self.now = 0.0
        self.slept: list[float] = []

    def sleep(self, seconds: float) -> None:
        self.slept.append(seconds)
        self.now += seconds


def _notifier(url: str = _URL, clock: _Clock | None = None) -> SlackNotifier:
    clock = clock or _Clock()
    return SlackNotifier(
        SlackNotifier.Config(webhook_url="env:HOOK"),
        resolver=SecretResolver(environ={"HOOK": url}),
        sleep=clock.sleep,
        clock=lambda: clock.now,
    )


def test_payload_golden() -> None:
    n = _notice(
        title="Ticket 7 <blocked> & waiting",
        body_md="<!channel> see `a < b`",
        links={"Ticket": "http://127.0.0.1:4210/t/7?a=1&b=2", "Log|x": "http://127.0.0.1:4210/a|b"},
    )
    assert payload(n) == {
        "text": "Ticket 7 &lt;blocked&gt; &amp; waiting",
        "blocks": [
            {
                "type": "section",
                "text": {"type": "mrkdwn", "text": "*Ticket 7 &lt;blocked&gt; &amp; waiting*"},
            },
            {"type": "context", "elements": [{"type": "mrkdwn", "text": ":warning: Warning"}]},
            {
                "type": "section",
                "text": {"type": "mrkdwn", "text": "&lt;!channel&gt; see `a &lt; b`"},
            },
            {
                "type": "context",
                "elements": [
                    {
                        "type": "mrkdwn",
                        "text": "<http://127.0.0.1:4210/t/7?a=1&amp;b=2|Ticket> · "
                        "<http://127.0.0.1:4210/a%7Cb|Log|x>",
                    }
                ],
            },
        ],
    }


def test_payload_stays_within_slack_limits() -> None:
    links = {f"link {i}": "http://127.0.0.1:4210/" + "x" * 500 for i in range(10)}
    message = payload(_notice(title="t" * 4000, body_md="&" * 4000, links=links))
    title, _, body, context = message["blocks"]
    assert len(title["text"]["text"]) <= 3000
    assert len(body["text"]["text"]) <= 3000
    assert body["text"]["text"].endswith("&amp;…")
    line = context["elements"][0]["text"]
    assert len(line) <= 3000
    assert line.endswith(">")


@pytest.mark.parametrize(
    "answer",
    [
        httpx.Response(200),
        httpx.Response(404),
        httpx.Response(302, headers={"location": "https://example.org/"}),
        httpx.ConnectError(f"cannot reach {_URL}"),
    ],
)
def test_webhook_url_not_logged(
    answer: httpx.Response | Exception, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG)
    with respx.mock:
        route = respx.post(_URL)
        if isinstance(answer, Exception):
            route.mock(side_effect=answer)
        else:
            route.mock(return_value=answer)
        notifier = _notifier()
        ok = notifier.send(_notice())
    assert ok is (isinstance(answer, httpx.Response) and answer.status_code == 200)
    assert _SECRET not in caplog.text
    assert _SECRET not in notifier.healthcheck().detail


def test_other_httpx_requests_are_still_logged(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.INFO)
    with respx.mock:
        respx.post(_URL).respond(200)
        respx.get("http://127.0.0.1:4210/").respond(200)
        _notifier().send(_notice())
        httpx.get("http://127.0.0.1:4210/")
    assert "http://127.0.0.1:4210/" in caplog.text
    assert _SECRET not in caplog.text


@pytest.mark.parametrize("status", [429, 503])
def test_retry_after_once(status: int) -> None:
    clock = _Clock()
    limited = httpx.Response(status, headers={"Retry-After": "3"})
    with respx.mock:
        route = respx.post(_URL).mock(side_effect=[limited, httpx.Response(200)])
        assert _notifier(clock=clock).send(_notice()) is True
    assert route.call_count == 2
    assert clock.slept == [3]

    clock = _Clock()
    with respx.mock:
        route = respx.post(_URL).mock(return_value=limited)
        assert _notifier(clock=clock).send(_notice()) is False
    assert route.call_count == 2
    assert clock.slept == [3]


@pytest.mark.parametrize("header", ["10", "3600", "soon", None])
def test_no_retry_when_the_wait_does_not_fit(header: str | None) -> None:
    clock = _Clock()
    headers = {} if header is None else {"Retry-After": header}
    with respx.mock:
        route = respx.post(_URL).respond(429, headers=headers)
        assert _notifier(clock=clock).send(_notice()) is False
    assert route.call_count == 1
    assert clock.slept == []


@pytest.mark.parametrize(
    "url",
    ["http://hooks.example.org/services/x", "https://hooks.example.org", "not a url", "https://[x"],
)
def test_bad_url_shape_is_not_sent(url: str) -> None:
    with respx.mock:  # no route: any request would fail the test
        notifier = _notifier(url)
        assert notifier.send(_notice()) is False
        assert notifier.healthcheck().ok is False
        assert not respx.calls


def test_healthcheck_says_that_only_the_shape_is_checked() -> None:
    result = _notifier().healthcheck()
    assert result.ok
    assert "shape" in result.detail
    assert "dry-run" in result.detail


def test_unresolvable_reference() -> None:
    notifier = SlackNotifier(
        SlackNotifier.Config(webhook_url="env:HOOK"), resolver=SecretResolver(environ={})
    )
    assert notifier.send(_notice()) is False
    assert notifier.healthcheck().ok is False


def test_config() -> None:
    config = plugins.validate_config("notifier", "slack", {"webhook_url": "env:HOOK"})
    assert isinstance(config, SlackNotifier.Config)
    assert config.timeout_s == 10
    with pytest.raises(ValidationError) as error:
        plugins.validate_config("notifier", "slack", {"webhook_url": _URL})
    assert _SECRET not in str(error.value)
    with pytest.raises(ValidationError):
        plugins.validate_config("notifier", "slack", {"webhook_url": "env:HOOK", "timeout_s": 11})


def test_payload_is_json() -> None:
    assert json.dumps(payload(_notice(severity="error", body_md="")))
