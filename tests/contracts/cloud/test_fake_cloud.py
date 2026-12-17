"""The fake torca Cloud (R3-FAKECLOUD): golden examples, schema checks, faults, signatures.

All in memory through Starlette's test client: no sockets, no network.
"""

from __future__ import annotations

import asyncio
import gzip
import json
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

from torca.contracts.cloud.base import PROTOCOL
from torca.contracts.cloud.messages import Limits, parse_message
from torca.contracts.cloud.signing import b64url, from_b64url, loads_strict, signed_bytes
from torca.testing.fake_cloud import (
    AnswerDroppedError,
    Ed25519Signer,
    FakeCloud,
    FakeToken,
    new_ulid,
)

HERE = Path(__file__).resolve().parent
NOW = datetime(2026, 12, 16, 10, 0, 2, tzinfo=UTC)
GOLDEN_TOKEN = "torca_c_FAKEgolden0000000000000000000"  # noqa: S105 - fake


def _load(name: str) -> dict[str, Any]:
    return json.loads((HERE / f"{name}.json").read_text(encoding="utf-8"))


class Clock:
    """A clock the test moves by hand."""

    def __init__(self, now: datetime = NOW) -> None:
        self.now = now

    def __call__(self) -> datetime:
        return self.now


@pytest.fixture
def clock() -> Clock:
    return Clock()


@pytest.fixture
def fake(clock: Clock) -> FakeCloud:
    return FakeCloud(clock=clock)


@pytest.fixture
def token(fake: FakeCloud) -> FakeToken:
    return fake.add_token(GOLDEN_TOKEN, scopes=("tickets",), bridge_id="brg_7Kq2")


@pytest.fixture
def http(fake: FakeCloud, token: FakeToken) -> Iterator[httpx.Client]:
    with fake.client(token.token) as client:
        yield client


def _hello(http: httpx.Client, **changes: Any) -> httpx.Response:
    return http.post("/connect/v1/hello", json={**_load("hello"), **changes})


def _sync(**changes: Any) -> dict[str, Any]:
    body = {
        "schema": PROTOCOL,
        "message": "sync",
        "epoch": "01JFX3Q5ZK0000000000000000",
        "instance_id": "ci_01JFX4",
        "clock": "2026-12-16T10:00:09Z",
    }
    return {**body, **changes}


def _event(table: str, ident: int) -> dict[str, Any]:
    return {
        "table": table,
        "id": ident,
        "time": "2026-12-16T09:59:00Z",
        "type": "ticket.state",
        "ticket_id": 42,
        "data": {},
    }


def _verify(fake: FakeCloud, raw: dict[str, Any]) -> None:
    public = Ed25519PublicKey.from_public_bytes(from_b64url(fake.signer.public_key))
    public.verify(from_b64url(raw["signature"]), signed_bytes(raw, "request"))


# Acceptance -------------------------------------------------------------------------------------


def test_fake_accepts_golden_examples(fake: FakeCloud, http: httpx.Client) -> None:
    """Every golden message the connector sends is accepted at its path; answers fit the schema."""
    answer = _hello(http)
    assert answer.status_code == 200, answer.text
    hello_answer = answer.json()
    fake.validate(hello_answer)
    golden_hello = _load("hello_answer")
    assert hello_answer["bridge_id"] == golden_hello["bridge_id"]
    # The fixture's fake key.
    assert hello_answer["keys"][0] == {**golden_hello["keys"][0], "not_after": None}
    assert hello_answer["scopes"] == ["share", "tickets"]

    fake.watch(GOLDEN_TOKEN, "log:0b5e7c3a-run-1")
    for name in ("sync", "sync_refused", "sync_forward", "logs", "rotate", "bye"):
        body = _load(name)
        response = http.post(f"/connect/v1/{body['message']}", json=body)
        assert response.status_code == 200, (name, response.text)
        message = response.json()
        fake.validate(message)
        assert type(parse_message(message)).__name__ == type(parse_message(body)).__name__ + (
            "Answer"
        )
        assert set(_load(f"{body['message']}_answer")) <= set(message) | {"position"}

    bridge = fake.bridge(GOLDEN_TOKEN)
    assert ("host", "worker-1") in bridge.records
    # Kept as received, unknown members too; the forward example came last.
    forward = {(r["kind"], r["key"]): r for r in _load("sync_forward")["records"]}
    assert bridge.records[("host", "worker-1")] == forward[("host", "worker-1")]
    assert bridge.position().events >= 1
    assert "01JFX7C9SY5G6T7V8W9X0Y1Z2A" in bridge.results
    assert bridge.log_lines("0b5e7c3a-run-1") == []  # offset 120: not contiguous from 0 yet
    assert "torca_c_FAKE0000000000000000000000000000" in fake.tokens
    assert bridge.instance_id is None  # after bye


def test_fake_signs_like_the_golden_example(fake: FakeCloud) -> None:
    """Ed25519 is deterministic: the fake key over the golden request gives the golden signature."""
    golden = _load("signing")["request"]["raw"]
    signer = Ed25519Signer.test_key()
    assert signer.public_key == _load("signing")["test_key"]["public_key"]
    assert b64url(signer.sign(signed_bytes(golden, "request"))) == golden["signature"]
    chain = _load("signing")["next_key_chain"]["raw"]
    not_after = datetime.fromisoformat(chain["not_after"]) if chain["not_after"] else None
    assert signer.chain(Ed25519Signer.next_test_key(), not_after) == chain


@pytest.mark.parametrize(
    ("body", "why"),
    [
        (_sync(epoch=""), "empty epoch"),
        ({k: v for k, v in _sync().items() if k != "epoch"}, "missing epoch"),
        (_sync(events=[{"table": "events", "id": 0}]), "event without time, id below 1"),
        (_sync(records=[{"kind": "host", "key": "worker-1"}]), "record without rev"),
        (
            _sync(
                records=[
                    {
                        "kind": "queue",
                        "key": "default",
                        "rev": "x",
                        "as_of": "2026-12-16T10:00:00Z",
                        "data": {"route": "default", "unstarted": "three"},
                    }
                ]
            ),
            "record data of a known kind against its schema",
        ),
        (_sync(full="yes"), "wrong type"),
        (_sync(message="logs"), "message does not fit the path"),
        ({"message": "sync"}, "no schema member"),
    ],
)
def test_fake_rejects_bad_schema(
    fake: FakeCloud, http: httpx.Client, body: dict[str, Any], why: str
) -> None:
    assert _hello(http).status_code == 200
    response = http.post("/connect/v1/sync", json=body)
    assert response.status_code == 400, why
    answer = response.json()
    assert answer["message"] == "refusal"
    assert answer["refusal"]["code"] == "bad_request"
    assert fake.bridge(GOLDEN_TOKEN).records == {}
    assert fake.bridge(GOLDEN_TOKEN).events == {}


@pytest.mark.parametrize(
    "raw",
    [
        b"not json",
        b"[1, 2]",
        b'{"schema": "torca.cloud/1", "message": "sync", "message": "bye"}',
        b'{"schema": "torca.cloud/1", "message": "sync", "epoch": "e", "x": {"a": 1, "a": 2}}',
    ],
)
def test_fake_rejects_bad_json(http: httpx.Client, raw: bytes) -> None:
    assert _hello(http).status_code == 200
    response = http.post(
        "/connect/v1/sync", content=raw, headers={"Content-Type": "application/json"}
    )
    assert response.status_code == 400
    assert response.json()["refusal"]["code"] == "bad_request"


def test_fake_dropped_answer(fake: FakeCloud, http: httpx.Client) -> None:
    """The effect is stored, the answer is lost; the same call again changes nothing."""
    assert _hello(http).status_code == 200
    body = _sync(
        records=_load("sync")["records"][:1],
        events=[_event("events", 1201), _event("ticket_events", 311)],
    )
    fake.drop_answer(call="sync")

    with pytest.raises(httpx.TransportError):
        http.post("/connect/v1/sync", json=body)

    bridge = fake.bridge(GOLDEN_TOKEN)
    stored = (dict(bridge.records), dict(bridge.events), bridge.position())
    assert len(stored[0]) == 1
    assert len(stored[1]) == 2
    assert fake.calls[-1].dropped
    assert fake.calls[-1].status == 200

    again = http.post("/connect/v1/sync", json=body)
    assert again.status_code == 200
    assert (dict(bridge.records), dict(bridge.events), bridge.position()) == stored
    assert again.json()["position"] == {"events": 1201, "ticket_events": 311}


# Faults -----------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("status", "code"),
    [
        (401, "unauthorized"),
        (409, "other_instance"),
        (426, "upgrade_required"),
        (429, "rate_limited"),
        (500, "unavailable"),
    ],
)
def test_fault_status(fake: FakeCloud, http: httpx.Client, status: int, code: str) -> None:
    assert _hello(http).status_code == 200
    fake.fail(status, call="sync", retry_after_s=7 if status == 429 else None)

    assert _hello(http).status_code == 200  # another call is not affected
    response = http.post("/connect/v1/sync", json=_sync(events=[_event("events", 5)]))
    assert response.status_code == status
    refusal = response.json()["refusal"]
    assert refusal["code"] == code
    assert fake.bridge(GOLDEN_TOKEN).events == {}  # nothing stored
    if status == 429:
        assert response.headers["Retry-After"] == "7"
        assert refusal["retry_after_s"] == 7
    if status == 426:
        assert refusal["protocols"] == [PROTOCOL]

    assert http.post("/connect/v1/sync", json=_sync()).status_code == 200  # used up


def test_fault_times_and_any_call(fake: FakeCloud, http: httpx.Client) -> None:
    fake.fail(500, times=2)
    assert _hello(http).status_code == 500
    assert _hello(http).status_code == 500
    assert _hello(http).status_code == 200
    with pytest.raises(ValueError, match="unknown call"):
        fake.fail(500, call="nope")


def test_fault_slow(clock: Clock, token: FakeToken) -> None:
    slept: list[float] = []

    async def sleep(seconds: float) -> None:
        slept.append(seconds)

    fake = FakeCloud(clock=clock, sleep=sleep)
    fake.tokens[token.token] = token
    fake.slow(12.5, call="hello")
    with fake.client(token.token) as http:
        assert _hello(http).status_code == 200
        assert _hello(http).status_code == 200
    assert slept == [12.5]


def test_dropped_answer_is_a_transport_error(fake: FakeCloud, http: httpx.Client) -> None:
    fake.drop_answer()
    with pytest.raises(AnswerDroppedError):
        _hello(http)
    assert fake.bridge(GOLDEN_TOKEN).instance_id == "ci_01JFX4"  # stored


# Tokens, instances, versions ----------------------------------------------------------------------


def test_unknown_and_revoked_token(fake: FakeCloud, http: httpx.Client) -> None:
    with fake.client("torca_c_FAKEnobody") as other:
        assert _hello(other).status_code == 401
    with fake.client() as anonymous:
        assert _hello(anonymous).status_code == 401
    assert _hello(http).status_code == 200
    fake.request(GOLDEN_TOKEN, "ticket.cancel", {"ticket_id": 42}, scope="tickets")
    fake.revoke(GOLDEN_TOKEN)
    response = http.post("/connect/v1/sync", json=_sync())
    assert response.status_code == 401
    assert response.json()["refusal"]["code"] == "unauthorized"
    assert fake.bridge(GOLDEN_TOKEN).pending == {}


def test_second_instance_gets_409_until_takeover(
    fake: FakeCloud, http: httpx.Client, clock: Clock
) -> None:
    assert _hello(http).status_code == 200
    second = _hello(http, instance_id="ci_second")
    assert second.status_code == 409
    assert second.json()["refusal"]["code"] == "other_instance"
    assert http.post("/connect/v1/sync", json=_sync(instance_id="ci_second")).status_code == 409

    clock.now += timedelta(minutes=3)  # the first one is silent: take over
    assert _hello(http, instance_id="ci_second").status_code == 200
    assert http.post("/connect/v1/sync", json=_sync()).status_code == 409  # the old one


def test_bye_frees_the_token(http: httpx.Client) -> None:
    assert _hello(http).status_code == 200
    bye = {"schema": PROTOCOL, "message": "bye", "clock": "2026-12-16T10:00:09Z"}
    assert http.post("/connect/v1/bye", json=bye).status_code == 200
    assert _hello(http, instance_id="ci_next").status_code == 200


def test_other_installation_gets_409(http: httpx.Client) -> None:
    assert _hello(http).status_code == 200
    response = _hello(http, installation="zz99")
    assert response.status_code == 409
    assert response.json()["refusal"]["code"] == "other_installation"


def test_version_mismatch_gets_426(http: httpx.Client) -> None:
    response = _hello(http, protocols=["torca.cloud/2"])
    assert response.status_code == 426
    assert response.json()["refusal"]["protocols"] == [PROTOCOL]
    response = _hello(http, schema="torca.cloud/2")
    assert response.status_code == 426


def test_limits_give_413(clock: Clock) -> None:
    fake = FakeCloud(clock=clock, limits=Limits(max_events=1, max_body_bytes=4000))
    token = fake.add_token()
    with fake.client(token.token) as http:
        assert _hello(http).status_code == 200
        events = [_event("events", 1), _event("events", 2)]
        response = http.post("/connect/v1/sync", json=_sync(events=events))
        assert response.status_code == 413
        assert response.json()["refusal"]["code"] == "too_large"
        big = _sync(prefect="x" * 5000)
        assert http.post("/connect/v1/sync", json=big).status_code == 413


def test_gzip_body(http: httpx.Client) -> None:
    raw = gzip.compress(json.dumps(_load("hello")).encode())
    response = http.post(
        "/connect/v1/hello",
        content=raw,
        headers={"Content-Type": "application/json", "Content-Encoding": "gzip"},
    )
    assert response.status_code == 200


# Copy, events, epochs -----------------------------------------------------------------------------


def test_positions_removed_and_full(fake: FakeCloud, http: httpx.Client) -> None:
    assert _hello(http).status_code == 200
    record = _load("sync")["records"][0]
    http.post("/connect/v1/sync", json=_sync(records=[record], events=[_event("events", 3)]))
    bridge = fake.bridge(GOLDEN_TOKEN)
    assert bridge.position().events == 3
    http.post("/connect/v1/sync", json=_sync(removed=[{"kind": "host", "key": "worker-1"}]))
    assert bridge.records == {}
    http.post("/connect/v1/sync", json=_sync(records=[record]))
    http.post("/connect/v1/sync", json=_sync(full=True))
    assert bridge.records == {}
    assert bridge.full_syncs == 1

    # hello reports the stored position, so the connector resumes after it.
    assert _hello(http).json()["position"] == {"events": 3, "ticket_events": 0}


def test_new_epoch_cancels_requests_and_starts_at_zero(fake: FakeCloud, http: httpx.Client) -> None:
    assert _hello(http).status_code == 200
    http.post("/connect/v1/sync", json=_sync(events=[_event("events", 900)]))
    raw = fake.request(GOLDEN_TOKEN, "ticket.cancel", {"ticket_id": 1}, scope="tickets")

    answer = _hello(http, epoch="01JFXNEWEPOCH0000000000000").json()
    assert answer["position"] == {"events": 0, "ticket_events": 0}
    bridge = fake.bridge(GOLDEN_TOKEN)
    assert bridge.cancelled == [raw["id"]]
    # An old-epoch sync is told to resync, and stores nothing.
    stale = http.post("/connect/v1/sync", json=_sync(events=[_event("events", 901)])).json()
    assert stale["resync"] is True
    assert ("01JFX3Q5ZK0000000000000000", "events", 901) not in bridge.events


def test_clock_offset_is_noted(fake: FakeCloud, http: httpx.Client) -> None:
    _hello(http, clock="2026-12-16T10:10:02Z")
    assert fake.bridge(GOLDEN_TOKEN).clock_offset_s == 600


# Requests, topics, logs, rotation -----------------------------------------------------------------


def test_requests_are_signed_and_redelivered_until_result(
    fake: FakeCloud, http: httpx.Client
) -> None:
    assert _hello(http).status_code == 200
    raw = fake.request(
        GOLDEN_TOKEN,
        "ticket.cancel",
        {"ticket_id": 42},
        scope="tickets",
        expect={"state": "running"},
        extra={"x_future": {"from": "a later minor"}},
    )
    _verify(fake, raw)
    assert raw["bridge_id"] == "brg_7Kq2"
    assert raw["epoch"] == "01JFX3Q5ZK0000000000000000"

    for _ in range(2):  # at least once: again until a result arrives
        text = http.post("/connect/v1/sync", json=_sync()).text
        (sent,) = loads_strict(text)["requests"]
        assert sent == raw  # unknown members kept: the signature still verifies
        _verify(fake, sent)

    result = {"id": raw["id"], "state": "done", "finished_at": "2026-12-16T10:00:10Z"}
    answer = http.post("/connect/v1/sync", json=_sync(results=[result])).json()
    assert answer["requests"] == []
    assert fake.bridge(GOLDEN_TOKEN).results[raw["id"]]["state"] == "done"


def test_request_needs_a_scope_for_unknown_names(fake: FakeCloud, token: FakeToken) -> None:
    with pytest.raises(ValueError, match="unknown request"):
        fake.request(token.token, "ticket.cancel", {"ticket_id": 1})


def test_generated_key_and_next_key_chain(clock: Clock) -> None:
    signer = Ed25519Signer.generate("gen-1")
    nxt = Ed25519Signer.generate("gen-2")
    fake = FakeCloud(clock=clock, signer=signer, next_signer=nxt)
    token = fake.add_token()
    with fake.client(token.token) as http:
        keys = _hello(http).json()["keys"]
    assert [key["key_id"] for key in keys] == ["gen-1", "gen-2"]
    public = Ed25519PublicKey.from_public_bytes(from_b64url(keys[0]["public_key"]))
    public.verify(from_b64url(keys[1]["signature"]), signed_bytes(keys[1], "key"))


def test_topics_and_log_lines(fake: FakeCloud, http: httpx.Client) -> None:
    assert _hello(http).status_code == 200
    assert http.post("/connect/v1/sync", json=_sync()).json()["topics"] == []
    fake.watch(GOLDEN_TOKEN, "log:run-7")
    answer = http.post("/connect/v1/sync", json=_sync()).json()
    assert [topic["name"] for topic in answer["topics"]] == ["log:run-7"]
    assert answer["next_interval_s"] == fake.intervals.watched_s

    logs = {
        "schema": PROTOCOL,
        "message": "logs",
        "epoch": "01JFX3Q5ZK0000000000000000",
        "run_id": "run-7",
        "offset": 0,
        "lines": ["a", "b"],
        "clock": "2026-12-16T10:00:05Z",
    }
    assert http.post("/connect/v1/logs", json=logs).json()["next_offset"] == 2
    assert http.post("/connect/v1/logs", json=logs).json()["next_offset"] == 2  # repeat
    fake.unwatch(GOLDEN_TOKEN, "log:run-7")
    assert http.post("/connect/v1/logs", json={**logs, "offset": 2, "lines": ["c"]}).json()["stop"]
    assert fake.bridge(GOLDEN_TOKEN).log_lines("run-7") == ["a", "b", "c"]
    tail = {**logs, "tail": True, "lines": ["boom"]}
    assert http.post("/connect/v1/logs", json=tail).json()["stop"] is True
    assert fake.bridge(GOLDEN_TOKEN).tails[("01JFX3Q5ZK0000000000000000", "run-7")] == ["boom"]


def test_rotation(fake: FakeCloud, http: httpx.Client, clock: Clock) -> None:
    assert _hello(http).status_code == 200
    fake.ask_rotate(GOLDEN_TOKEN)
    assert http.post("/connect/v1/sync", json=_sync()).json()["rotate"] is True

    new = "torca_c_FAKErotated000000000000000000"
    rotate = {
        "schema": PROTOCOL,
        "message": "rotate",
        "new_token": new,
        "clock": "2026-12-16T10:00:06Z",
    }
    first = http.post("/connect/v1/rotate", json=rotate)
    assert first.status_code == 200
    # Dropped answer: the same rotate again gets the same answer.
    assert http.post("/connect/v1/rotate", json=rotate).json() == first.json()
    expires = datetime.fromisoformat(first.json()["old_token_expires_at"])
    assert expires == NOW.replace(microsecond=0) + timedelta(hours=24)
    assert http.post("/connect/v1/sync", json=_sync()).json()["rotate"] is False

    # Both work until the new one is used once.
    assert http.post("/connect/v1/sync", json=_sync()).status_code == 200
    with fake.client(new) as rotated:
        assert rotated.post("/connect/v1/sync", json=_sync()).status_code == 200
    assert http.post("/connect/v1/sync", json=_sync()).status_code == 401


def test_old_token_expires_after_a_day(fake: FakeCloud, http: httpx.Client, clock: Clock) -> None:
    assert _hello(http).status_code == 200
    rotate = {
        "schema": PROTOCOL,
        "message": "rotate",
        "new_token": "torca_c_FAKEneverused00000000000000",
        "clock": "2026-12-16T10:00:06Z",
    }
    assert http.post("/connect/v1/rotate", json=rotate).status_code == 200
    clock.now += timedelta(hours=25)
    assert http.post("/connect/v1/sync", json=_sync()).status_code == 401


def test_ulid_shape() -> None:
    ident = new_ulid(NOW)
    assert len(ident) == 26
    assert ident[:10] == new_ulid(NOW)[:10]  # time part
    assert set(ident) <= set("0123456789ABCDEFGHJKMNPQRSTVWXYZ")


def test_tokens_are_marked_fake(fake: FakeCloud) -> None:
    assert fake.add_token().token.startswith("torca_c_FAKE")


def test_async_transport(fake: FakeCloud, token: FakeToken) -> None:
    async def run() -> int:
        async with httpx.AsyncClient(
            transport=fake.async_transport(),
            base_url="https://cloud.example.org",
            headers={"Authorization": f"Bearer {token.token}"},
        ) as client:
            response = await client.post("/connect/v1/hello", json=_load("hello"))
            return response.status_code

    assert asyncio.run(run()) == 200


def test_hello_without_protocols_uses_the_default(http: httpx.Client) -> None:
    body = {k: v for k, v in _load("hello").items() if k != "protocols"}
    assert http.post("/connect/v1/hello", json=body).status_code == 200
