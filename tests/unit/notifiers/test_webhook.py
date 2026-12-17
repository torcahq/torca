import json
import logging

import httpx
import pytest
import respx
from pydantic import ValidationError

from torca.config.schema import NotifyConfig
from torca.notifiers.webhook import WebhookNotifier
from torca.notify import build_notifiers
from torca.plugins import Notification, SecretResolver

URL = "http://127.0.0.1:4210/notify"
TOKEN = "FAKE-webhook-token-0000"  # noqa: S105 - a fake
REF = "env:HOOK_TOKEN"


def mk() -> Notification:
    return Notification(
        kind="host_offline",
        severity="warning",
        title="Host host-a down",
        body_md="line one\nline two",
        links={"ticket": "http://127.0.0.1:4210/t/1"},
        dedup_key="k",
        facts={"host": "host-a"},
    )


def notifier(**keys: object) -> WebhookNotifier:
    return WebhookNotifier(
        WebhookNotifier.Config.model_validate({"url": URL, **keys}),
        resolver=SecretResolver(environ={"HOOK_TOKEN": TOKEN}),
    )


@respx.mock
def test_payload_schema() -> None:
    route = respx.post(URL).respond(200)
    assert notifier().send(mk()) is True
    request = route.calls.last.request
    assert request.headers["content-type"] == "application/json"
    assert json.loads(request.content) == {
        "schema": "torca.notification/1",
        "kind": "host_offline",
        "severity": "warning",
        "title": "Host host-a down",
        "body_md": "line one\nline two",
        "links": {"ticket": "http://127.0.0.1:4210/t/1"},
        "dedup_key": "k",
        "facts": {"host": "host-a"},
    }


@respx.mock
def test_bearer_header() -> None:
    route = respx.post(URL).respond(200)
    assert notifier(token=REF, headers={"X-Source": "torca"}).send(mk()) is True
    sent = route.calls.last.request.headers
    assert sent["authorization"] == f"Bearer {TOKEN}"
    assert sent["x-source"] == "torca"
    assert notifier().send(mk()) is True
    assert "authorization" not in route.calls.last.request.headers


@pytest.mark.parametrize(
    "outcome", [200, 500, httpx.ConnectError(f"refused {TOKEN}"), ValueError(f"bad {TOKEN}")]
)
@respx.mock
def test_token_not_logged(outcome: int | Exception, caplog: pytest.LogCaptureFixture) -> None:
    route = respx.post(URL)
    if isinstance(outcome, int):
        route.respond(outcome, text=TOKEN)
    else:
        route.mock(side_effect=outcome)
    channel = notifier(token=REF)
    with caplog.at_level(logging.DEBUG):
        assert channel.send(mk()) is (outcome == 200)
    assert route.called
    assert TOKEN not in caplog.text


@pytest.mark.parametrize("status", [301, 404])
@respx.mock
def test_non_2xx_is_false(status: int) -> None:
    respx.post(URL).respond(status, headers={"location": URL})
    assert notifier().send(mk()) is False


@respx.mock
def test_unresolvable_token_sends_nothing() -> None:
    route = respx.post(URL).respond(200)
    assert notifier(token=REF + "_UNSET").send(mk()) is False
    assert not route.called


@pytest.mark.parametrize(
    "keys",
    [
        {},
        {"url": "127.0.0.1:4210"},
        {"url": "ftp://127.0.0.1/notify"},
        {"url": URL, "token": TOKEN},
        {"url": URL, "timeout_s": 0},
        {"url": URL, "token": REF, "headers": {"authorization": "x"}},
        {"url": URL, "colour": "red"},
    ],
)
def test_bad_config(keys: dict[str, object]) -> None:
    with pytest.raises(ValidationError) as error:
        WebhookNotifier.Config.model_validate(keys)
    assert TOKEN not in str(error.value)


def test_built_from_channel_table() -> None:
    cfg = NotifyConfig.model_validate({"channels": {"hook": {"type": "webhook", "url": URL}}})
    built = build_notifiers(cfg)["hook"]
    assert isinstance(built, WebhookNotifier)
    assert built.healthcheck().model_dump() == {"ok": True, "detail": "not checked"}
