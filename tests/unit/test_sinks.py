"""Event sinks (:mod:`torca.sinks`): cursor, batching, filtering, backoff and secrets."""

from __future__ import annotations

import contextlib
import itertools
import json
import logging
from pathlib import Path
from typing import Any

import httpx
import pytest
import respx
from pydantic import ValidationError

from tests.unit.core.test_reconcile import Env, env
from torca.config.schema import TorcaConfig
from torca.sinks import SinkError, forward
from torca.store import Store

__all__ = ["env"]  # keeps the imported fixture from looking unused

URL = "http://127.0.0.1:4299/hook"
TOKEN = "sink-FAKE-0000000000000000"  # noqa: S105 - a fake secret


@pytest.fixture(autouse=True)
def data(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    folder = tmp_path / "data"
    monkeypatch.setenv("TORCA_DATA_DIR", str(folder))
    return folder


@pytest.fixture
def store(data: Path) -> Store:
    return Store(data / "torca.db")


def config(**sink: Any) -> TorcaConfig:
    return TorcaConfig.model_validate(
        {"events": {"sinks": [{"name": "ops", "type": "webhook", "url": URL, **sink}]}}
    )


def add(store: Store, *types: str) -> None:
    for type_ in types:
        store.append_event(type_, data={"n": 1})


def sent(route: respx.Route) -> list[list[str]]:
    """The event types of each request."""
    return [[e["type"] for e in json.loads(c.request.content)["events"]] for c in route.calls]


def cursor(data: Path) -> int:
    return int((data / "sinks" / "ops.cursor").read_text())


@respx.mock
def test_batch_posted_and_cursor_advanced(store: Store, data: Path) -> None:
    route = respx.post(URL).respond(204)
    add(store, "job.submitted", "job.finished", "item.done")
    cfg = config(from_start=True, batch_max=2)

    forward(cfg, store, "inst")
    assert cursor(data) == 2
    forward(cfg, store, "inst")
    forward(cfg, store, "inst")  # nothing new: nothing is sent

    assert sent(route) == [["job.submitted", "job.finished"], ["item.done"]]
    assert cursor(data) == 3
    body = json.loads(route.calls[0].request.content)
    assert (body["schema"], body["installation"]) == ("torca.events/1", "inst")
    assert body["events"][0]["id"] == 1
    assert body["events"][0]["data"] == {"n": 1}
    assert "Authorization" not in route.calls[0].request.headers
    assert route.calls[0].request.extensions["timeout"]["read"] == 10.0


@respx.mock
@pytest.mark.parametrize(
    "failure",
    [httpx.Response(500), httpx.Response(302), httpx.ConnectError("refused")],
    ids=["500", "redirect", "unreachable"],
)
def test_error_keeps_cursor(store: Store, data: Path, failure: Any) -> None:
    route = respx.post(URL).mock(side_effect=[failure, httpx.Response(200)])
    add(store, "job.finished")
    cfg = config(from_start=True)

    with pytest.raises(SinkError, match="ops: "):
        forward(cfg, store, "inst")
    assert cursor(data) == 0

    for _ in range(3):  # two passes skipped, then the retry
        forward(cfg, store, "inst")
    assert sent(route) == [["job.finished"], ["job.finished"]]
    assert cursor(data) == 1


@respx.mock
def test_kind_filter_globs(store: Store, data: Path) -> None:
    route = respx.post(URL).respond(200)
    add(store, "job.finished", "reconcile.lease_expired", "item.done", "watch.auth_failed")
    cfg = config(from_start=True, kinds=["job.*", "item.*"])

    forward(cfg, store, "inst")
    assert sent(route) == [["job.finished", "item.done"]]
    assert cursor(data) == 4  # past the events that were left out

    add(store, "watch.route_served")
    forward(cfg, store, "inst")
    assert route.call_count == 1
    assert cursor(data) == 5


@respx.mock
def test_new_sink_starts_at_end(store: Store, data: Path) -> None:
    route = respx.post(URL).respond(200)
    add(store, "job.submitted", "job.finished")
    cfg = config()

    forward(cfg, store, "inst")
    assert route.call_count == 0
    assert cursor(data) == 2

    add(store, "item.done")
    forward(cfg, store, "inst")
    assert sent(route) == [["item.done"]]


@respx.mock
def test_backoff(store: Store, data: Path) -> None:
    route = respx.post(URL).respond(503)
    add(store, "job.finished")
    cfg = config(from_start=True)  # interval 60 s: at most 30 passes are skipped

    tried = []
    for number in range(130):
        before = route.call_count
        with contextlib.suppress(SinkError):
            forward(cfg, store, "inst")
        if route.call_count > before:
            tried.append(number)
    gaps = [b - a - 1 for a, b in itertools.pairwise(tried)]
    assert gaps == [2, 4, 8, 16, 30, 30, 30]

    route.respond(200)
    for _ in range(31):
        forward(cfg, store, "inst")
    assert cursor(data) == 1
    assert not (data / "sinks" / "ops.backoff").exists()


@respx.mock
def test_failing_sink_does_not_stop_others(store: Store) -> None:
    other = "http://127.0.0.1:4298/hook"
    respx.post(URL).respond(500)
    route = respx.post(other).respond(200)
    add(store, "job.finished")
    sinks = [
        {"name": "ops", "type": "webhook", "url": URL, "from_start": True},
        {"name": "audit", "type": "webhook", "url": other, "from_start": True},
    ]

    with pytest.raises(SinkError):
        forward(TorcaConfig.model_validate({"events": {"sinks": sinks}}), store, "inst")
    assert sent(route) == [["job.finished"]]


@respx.mock
def test_token_not_logged(
    store: Store, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.setenv("SINK_TOKEN", TOKEN)
    route = respx.post(URL).mock(side_effect=httpx.ConnectError(f"refused {TOKEN}"))
    add(store, "job.finished")
    caplog.set_level(logging.DEBUG)

    with pytest.raises(SinkError) as raised:
        forward(config(from_start=True, token="env:SINK_TOKEN"), store, "inst")  # noqa: S106 - a ref

    assert route.calls[0].request.headers["Authorization"] == f"Bearer {TOKEN}"
    assert "event sink ops: ConnectError" in caplog.text
    assert TOKEN not in caplog.text
    assert TOKEN not in str(raised.value)


@respx.mock
def test_reconcile_step_forwards_and_reports_failure(env: Env) -> None:
    respx.post(URL).respond(500)
    env.config = config(from_start=True)
    add(env.store, "job.finished")

    out = env.reconcile()

    assert "step torca.core.steps.event_sinks: ops: HTTP 500" in out.skipped


@pytest.mark.parametrize(
    "sink",
    [
        {"name": "../ops"},
        {"url": "ftp://127.0.0.1/hook"},
        {"url": "http://user:pw@127.0.0.1/hook"},
        {"token": "plain-FAKE-value"},
        {"kinds": []},
    ],
)
def test_invalid_sink_rejected(sink: dict[str, Any]) -> None:
    with pytest.raises(ValidationError):
        config(**sink)


def test_duplicate_names_rejected() -> None:
    sink = {"name": "ops", "type": "webhook", "url": URL}
    with pytest.raises(ValidationError, match="unique"):
        TorcaConfig.model_validate({"events": {"sinks": [sink, {**sink, "name": "OPS"}]}})
