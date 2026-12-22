"""What the connector reads back or receives is parsed once: pinned keys, ``expect`` and the ledger.

The pinned keys file fails closed (a key that does not validate verifies nothing), an ``expect``
with a state torca does not know is a bad request, and a ledger entry that does not load costs
that entry only.
"""

from __future__ import annotations

import json
import logging
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from torca.cloud import actions
from torca.cloud.state import STATE_FILE, ConnectorState, load_state, save_state
from torca.contracts.cloud.messages import Expect, SyncAnswer
from torca.contracts.cloud.signing import b64url, signed_bytes
from torca.control.cloud import read_pinned
from torca.model import ItemState
from torca.testing.fake_cloud import Ed25519Signer

NOW = datetime(2026, 12, 22, 10, 0, tzinfo=UTC)
SIGNER = Ed25519Signer.test_key()


def signed(**extra: Any) -> dict[str, Any]:
    raw: dict[str, Any] = {
        "id": "01JFAKE0000000000000000000",
        "name": "pause_host",
        "scope": "tickets",
        "bridge_id": "brg_1",
        "epoch": "e1",
        "args": {"host": "host-a"},
        "expect": {},
        "created_by": "cloud:mem_1",
        "created_at": "2026-12-22T09:59:00Z",
        "expires_at": "2026-12-22T10:04:00Z",
        "key_id": SIGNER.key_id,
        **extra,
    }
    raw["signature"] = b64url(SIGNER.sign(signed_bytes(raw, "request")))
    return raw


def keys_file(tmp_path: Path, *keys: dict[str, Any]) -> Path:
    path = tmp_path / "cloud-keys.json"
    path.write_text(json.dumps({"bridge_id": "brg_1", "keys": list(keys)}), encoding="utf-8")
    return path


def verify(path: Path) -> None:
    actions._verify(signed(), read_pinned(path).keys, NOW)


# Pinned keys -------------------------------------------------------------------------------------


@pytest.mark.parametrize("not_after", [None, "absent", "2027-01-01T00:00:00Z"])
def test_a_key_without_expiry_or_not_expired_verifies(
    tmp_path: Path, not_after: str | None
) -> None:
    key = SIGNER.signing_key()
    if not_after == "absent":
        del key["not_after"]
    else:
        key["not_after"] = not_after
    del key["alg"]  # what older files may lack: ed25519
    verify(keys_file(tmp_path, key))


def test_an_expired_key_is_refused(tmp_path: Path) -> None:
    path = keys_file(tmp_path, SIGNER.signing_key(NOW - timedelta(seconds=1)))
    with pytest.raises(actions.Refused, match="expired") as refused:
        verify(path)
    assert refused.value.code == "bad_signature"


@pytest.mark.parametrize(
    "not_after", [1_900_000_000, True, ["2027-01-01T00:00:00Z"], {}, "never", "2027-01-01T00:00"]
)
def test_a_key_with_an_unreadable_expiry_verifies_nothing(
    tmp_path: Path, not_after: object, caplog: pytest.LogCaptureFixture
) -> None:
    key = {**SIGNER.signing_key(), "not_after": not_after}
    path = keys_file(tmp_path, key)
    with caplog.at_level(logging.WARNING), pytest.raises(actions.Refused, match="not pinned"):
        verify(path)
    assert read_pinned(path).keys == []
    assert "not_after" in caplog.text
    assert str(path) in caplog.text
    if isinstance(not_after, (str, int)) and not isinstance(not_after, bool):
        assert str(not_after) not in caplog.text  # the field is named, never the value


def test_a_key_of_an_unknown_alg_verifies_nothing(tmp_path: Path) -> None:
    path = keys_file(tmp_path, {**SIGNER.signing_key(), "alg": "rsa"})
    with pytest.raises(actions.Refused) as refused:
        verify(path)
    assert refused.value.code == "bad_signature"


@pytest.mark.parametrize("field", ["key_id", "public_key"])
def test_a_key_with_a_wrong_type_verifies_nothing(tmp_path: Path, field: str) -> None:
    path = keys_file(tmp_path, {**SIGNER.signing_key(), field: 7})
    with pytest.raises(actions.Refused):
        verify(path)
    assert read_pinned(path).keys == []


def test_one_bad_key_leaves_the_others_usable(tmp_path: Path) -> None:
    other = Ed25519Signer.next_test_key().signing_key()
    path = keys_file(tmp_path, {**other, "not_after": 5}, SIGNER.signing_key())
    verify(path)
    assert [k.key_id for k in read_pinned(path).keys] == [SIGNER.key_id]


@pytest.mark.parametrize("content", ["", "[]", "{", '{"keys": {"a": 1}}', '{"keys": [1, "x"]}'])
def test_an_unreadable_keys_file_pins_nothing(tmp_path: Path, content: str) -> None:
    path = tmp_path / "cloud-keys.json"
    path.write_text(content, encoding="utf-8")
    assert read_pinned(path).keys == []
    with pytest.raises(actions.Refused, match="not pinned"):
        verify(path)


def test_the_keys_file_of_connect_reads_back(tmp_path: Path) -> None:
    path = tmp_path / "cloud-keys.json"
    path.write_text(
        json.dumps(
            {
                "url": "https://cloud.example",
                "bridge_id": "brg_1",
                "bridge_name": "lab",
                "scopes": ["share", "tickets"],
                "pinned_at": "2026-12-01T09:00:00.123456+00:00",
                "keys": [SIGNER.signing_key()],
                "later": "ignored",
            }
        ),
        encoding="utf-8",
    )
    pinned = read_pinned(path)
    assert pinned.bridge_name == "lab"
    assert pinned.scopes == ["share", "tickets"]
    assert pinned.pinned_at == "2026-12-01T09:00:00.123456+00:00"
    assert [k.key_id for k in pinned.keys] == [SIGNER.key_id]
    assert read_pinned(tmp_path / "missing.json").scopes is None


# expect ------------------------------------------------------------------------------------------


def test_expect_state_is_the_item_state() -> None:
    assert Expect.model_validate({"state": "ready"}).state is ItemState.READY


def test_a_request_with_an_unknown_state_is_a_bad_request_alone() -> None:
    bad, good = signed(expect={"state": "sleeping"}), signed(id="01JFAKE0000000000000000001")
    answer = SyncAnswer.model_validate({"requests": [bad, good], "clock": "2026-12-22T10:00:00Z"})
    assert [r.id for r in answer.requests] == [good["id"]]
    with pytest.raises(actions.Refused) as refused:
        actions.check(
            bad,
            keys=[],
            now=NOW,
            local=NOW,
            bridge_id="brg_1",
            epoch="e1",
            token_scopes=["tickets"],
            accept=["tickets"],
            handlers={},
        )
    assert refused.value.code == "bad_request"
    assert refused.value.request is None


# The ledger --------------------------------------------------------------------------------------

PRESENT = {
    "version": 1,
    "epoch": "20261222T095000Z-3f9a00112233",
    "url": "https://cloud.example",
    "bridge_id": "brg_1",
    "token": "FAKE456789abcdef",
    "events": {"id": 12, "ts": "2026-12-22 09:59:59"},
    "ticket_events": {"id": 3, "ts": None},
    "revs": {"host": {"host-a": "r1"}},
    "stopped": None,
    "tail_mark": 12,
    "tailed": ["job-1"],
    "actions": {
        "01JFAKE0000000000000000000": {
            "state": "done",
            "expires_at": "2026-12-22T10:04:00+00:00",
            "result": {
                "id": "01JFAKE0000000000000000000",
                "state": "done",
                "refusal": None,
                "result": {"paused": "host:host-a", "event": False},
                "finished_at": "2026-12-22T10:00:01.250000Z",
            },
            "reported": True,
        },
        "01JFAKE0000000000000000001": {
            "state": "refused",
            "expires_at": "2026-12-22T10:04:00+00:00",
            "result": {
                "id": "01JFAKE0000000000000000001",
                "state": "refused",
                "refusal": {
                    "code": "changed",
                    "reason": "ticket 4 changed",
                    "retry_after_s": None,
                    "protocols": None,
                },
                "result": {},
                "finished_at": "2026-12-22T10:00:02Z",
            },
            "reported": False,
        },
        "01JFAKE0000000000000000002": {
            "state": "started",
            "expires_at": "2026-12-22T10:04:00+00:00",
            "result": None,
            "reported": False,
        },
    },
}


def test_a_state_file_of_the_present_version_loads(tmp_path: Path) -> None:
    path = tmp_path / STATE_FILE
    path.write_text(json.dumps(PRESENT), encoding="utf-8")
    state = load_state(path)
    assert state is not None
    done, refused, started = state.actions.values()
    assert done.state == "done"
    assert done.reported
    assert done.result is not None
    assert done.result.result == {"paused": "host:host-a", "event": False}
    assert refused.result is not None
    assert refused.result.refusal is not None
    assert refused.result.refusal.code == "changed"
    assert started.state == "started"
    assert started.result is None
    assert started.expires_at == datetime(2026, 12, 22, 10, 4, tzinfo=UTC)

    # What this version writes, an older one reads: plain JSON, times in ISO form.
    save_state(path, state)
    written = json.loads(path.read_text(encoding="utf-8"))
    for entry in written["actions"].values():
        datetime.fromisoformat(entry["expires_at"])
        assert entry["result"] is None or isinstance(entry["result"], dict)
    assert load_state(path) == state


@pytest.mark.parametrize(
    "broken",
    [
        {"state": "paused", "expires_at": "2026-12-22T10:04:00+00:00"},
        {"state": "done", "expires_at": "soon"},
        {"state": "done", "expires_at": "2026-12-22T10:04:00+00:00", "result": {"id": 1}},
        "not an entry",
    ],
)
def test_one_entry_that_does_not_load_costs_only_that_entry(
    tmp_path: Path, broken: object, caplog: pytest.LogCaptureFixture
) -> None:
    data = json.loads(json.dumps(PRESENT))
    data["actions"]["01JFAKE0000000000000000009"] = broken
    path = tmp_path / STATE_FILE
    path.write_text(json.dumps(data), encoding="utf-8")
    with caplog.at_level(logging.WARNING):
        state = load_state(path)
    assert state is not None
    assert state.epoch == PRESENT["epoch"]  # no new epoch
    assert len(state.actions) == 4
    kept = state.actions["01JFAKE0000000000000000009"]
    assert kept.state == "started"  # reported unknown at the start, never run
    assert kept.expires_at is None
    assert "01JFAKE0000000000000000009" in caplog.text
    assert "soon" not in caplog.text


def test_unknown_fields_of_a_later_version_are_ignored() -> None:
    data = json.loads(json.dumps(PRESENT))
    data["later"] = {"x": 1}
    data["actions"]["01JFAKE0000000000000000000"]["later"] = True
    state = ConnectorState.model_validate(data)
    assert state.actions["01JFAKE0000000000000000000"].state == "done"
