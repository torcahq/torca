import logging
from collections.abc import Iterator
from email.header import decode_header, make_header
from typing import Any

import httpx
import pytest
import respx
from pydantic import ValidationError

from torca.config.schema import NotifyConfig
from torca.config.secrets import SecretResolver
from torca.notifiers.ntfy import MAX_BODY_BYTES, NtfyNotifier
from torca.notify import build_notifiers
from torca.plugins import Notification
from torca.redact import Redactor

URL = "http://127.0.0.1:8090"
TOKEN = "tk_" + "FAKE" + "0" * 24


@pytest.fixture
def server() -> Iterator[respx.MockRouter]:
    with respx.mock(assert_all_called=False) as router:
        router.post(f"{URL}/torca", name="publish").respond(200, json={})
        router.get(f"{URL}/v1/health", name="health").respond(200, json={"healthy": True})
        yield router


def channel(token: str = "", url: str = URL) -> NtfyNotifier:
    return NtfyNotifier(
        NtfyNotifier.Config(url=url, topic="torca", token=token),
        resolver=SecretResolver(environ={"NTFY_TOKEN": TOKEN}, redactor=Redactor()),
    )


def mk(**changes: Any) -> Notification:
    fields: dict[str, Any] = {
        "kind": "blocked",
        "severity": "warning",
        "title": "Ticket 7 is blocked",
        "body_md": "**why**: tests fail",
        "links": {"pr": "https://example.org/pr/1", "log": "https://example.org/log"},
        "dedup_key": "k",
    }
    return Notification(**{**fields, **changes})


def test_headers_golden(server: respx.MockRouter) -> None:
    assert channel("env:NTFY_TOKEN").send(mk()) is True
    request = server["publish"].calls.last.request
    ours = ("title", "priority", "tags", "click", "markdown", "authorization")
    assert {k: v for k, v in request.headers.items() if k in ours} == {
        "title": "Ticket 7 is blocked",
        "priority": "4",
        "tags": "blocked",
        "click": "https://example.org/pr/1",
        "markdown": "yes",
        "authorization": f"Bearer {TOKEN}",
    }
    assert request.content == b"**why**: tests fail"


@pytest.mark.parametrize(("severity", "priority"), [("error", "5"), ("info", "3")])
def test_priority(server: respx.MockRouter, severity: str, priority: str) -> None:
    assert channel().send(mk(severity=severity)) is True
    assert server["publish"].calls.last.request.headers["Priority"] == priority


def test_no_token_and_no_link(server: respx.MockRouter) -> None:
    assert channel(url=f"{URL}/").send(mk(links={})) is True
    headers = server["publish"].calls.last.request.headers
    assert "Authorization" not in headers
    assert "Click" not in headers


def test_title_outside_ascii_and_with_line_breaks(server: respx.MockRouter) -> None:
    assert channel().send(mk(title=" Zürich\r\nPriority: 1 — down ")) is True
    title = server["publish"].calls.last.request.headers["Title"]
    assert title.isascii()
    assert str(make_header(decode_header(title))) == "Zürich  Priority: 1 — down"


def test_long_body_is_cut(server: respx.MockRouter) -> None:
    assert channel().send(mk(body_md="é" * MAX_BODY_BYTES)) is True
    body = server["publish"].calls.last.request.content
    assert len(body) <= MAX_BODY_BYTES
    assert body.decode().endswith("é\n…")


@pytest.mark.parametrize("status", [301, 401, 500])
def test_refused_status_is_false(server: respx.MockRouter, status: int) -> None:
    server["publish"].respond(status)
    assert channel().send(mk()) is False


def test_unresolved_token_sends_nothing(server: respx.MockRouter) -> None:
    broken = channel("env:NTFY_UNSET")
    assert broken.send(mk()) is False
    assert broken.healthcheck().ok is False
    assert not server.calls


def test_token_not_logged(server: respx.MockRouter, caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.DEBUG)
    notifier = channel("env:NTFY_TOKEN")
    assert notifier.send(mk()) is True
    server["publish"].respond(403, text=f"bad token {TOKEN}")
    assert notifier.send(mk()) is False
    error = httpx.ConnectError(f"Bearer {TOKEN}")
    server["publish"].mock(side_effect=error)
    server["health"].mock(side_effect=error)
    assert notifier.send(mk()) is False
    assert TOKEN not in notifier.healthcheck().detail
    assert "ConnectError" in caplog.text
    assert TOKEN not in caplog.text


def test_healthcheck(server: respx.MockRouter) -> None:
    assert channel().healthcheck().ok is True
    server["health"].respond(200, json={"healthy": False})
    assert channel().healthcheck().ok is False
    server["health"].respond(200, text="<html>")
    assert channel().healthcheck().ok is False


def test_built_from_config() -> None:
    table = {"type": "ntfy", "url": URL, "topic": "torca", "timeout_s": 3}
    cfg = NotifyConfig.model_validate({"channels": {"phone": table}})
    assert isinstance(build_notifiers(cfg)["phone"], NtfyNotifier)


@pytest.mark.parametrize(
    "keys",
    [
        {"url": "127.0.0.1:8090"},
        {"url": "http://user:FAKE@127.0.0.1:8090"},
        {"topic": "a/b"},
        {"topic": ""},
        {"timeout_s": 0},
        {"token": "tk_literal"},
    ],
)
def test_bad_config(keys: dict[str, Any]) -> None:
    with pytest.raises(ValidationError) as refused:
        NtfyNotifier.Config.model_validate({"url": URL, "topic": "torca", **keys})
    assert "tk_literal" not in str(refused.value)
