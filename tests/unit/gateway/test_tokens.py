"""Per-host gateway tokens: issue, verify, revoke, and what the store keeps."""

import sqlite3
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from torca.gateway import tokens
from torca.store import DB_NAME, Store

START = datetime(2026, 1, 1, tzinfo=UTC)


class Clock:
    def __init__(self) -> None:
        self.now = START

    def __call__(self) -> datetime:
        return self.now


@pytest.fixture
def clock() -> Clock:
    return Clock()


@pytest.fixture
def store(tmp_path: Path, clock: Clock) -> Store:
    return Store(tmp_path / DB_NAME, clock=clock)


def test_add_verify(store: Store) -> None:
    token, row = tokens.issue(store, "worker-1", "cli:octo-maintainer")
    assert token.startswith("torca_h_")
    assert len(token) == len("torca_h_") + 43
    assert row.prefix == token[:12]
    assert (row.host, row.created_at, row.revoked_at) == ("worker-1", START, None)
    assert tokens.verify(store, token) == "worker-1"
    other, _ = tokens.issue(store, "worker-2", "cli:octo-maintainer")
    assert other != token
    assert tokens.verify(store, other) == "worker-2"


def test_revoked_refused(store: Store) -> None:
    token, row = tokens.issue(store, "worker-1", "cli:octo-maintainer")
    kept, _ = tokens.issue(store, "worker-1", "cli:octo-maintainer")
    revoked = store.revoke_host_tokens(prefix=row.prefix)
    assert [r.prefix for r in revoked] == [row.prefix]
    assert revoked[0].revoked_at == START
    assert tokens.verify(store, token) is None
    assert tokens.verify(store, kept) == "worker-1"
    assert store.revoke_host_tokens(prefix=row.prefix) == []  # already revoked
    assert len(store.revoke_host_tokens(host="worker-1")) == 1
    assert tokens.verify(store, kept) is None


def test_wrong_token_refused(store: Store) -> None:
    token, _ = tokens.issue(store, "worker-1", "cli:octo-maintainer")
    flipped = token[:-1] + ("A" if token[-1] != "A" else "B")
    assert tokens.verify(store, flipped) is None  # known prefix, wrong secret
    assert tokens.verify(store, tokens.new_token()) is None  # unknown prefix
    assert tokens.verify(store, token[12:]) is None  # no marker
    assert tokens.verify(store, "") is None
    assert tokens.verify(store, token + "x" * 200) is None  # too long to hash
    assert tokens.verify(store, token + "x") is None


def test_only_hash_stored(store: Store) -> None:
    token, _ = tokens.issue(store, "worker-1", "cli:octo-maintainer")
    db = sqlite3.connect(store.path)
    try:
        db.row_factory = sqlite3.Row
        (row,) = db.execute("SELECT * FROM host_tokens").fetchall()
        dumped = "\n".join(db.iterdump())
    finally:
        db.close()
    assert row["prefix"] == token[:12]
    assert row["hash"].startswith("scrypt$")
    assert token not in row["hash"]
    assert token[12:] not in dumped
    assert token not in store.path.read_bytes().decode("latin-1")
    # The salt is per token: the same token hashes differently twice.
    assert tokens.hash_token(token) != tokens.hash_token(token)


def test_last_used_rate_limited(store: Store, clock: Clock) -> None:
    token, row = tokens.issue(store, "worker-1", "cli:octo-maintainer")

    def last_used() -> datetime | None:
        found = store.find_host_token(row.prefix)
        assert found is not None
        return found.last_used_at

    assert last_used() is None
    assert tokens.verify(store, token) == "worker-1"
    assert last_used() == START
    clock.now = START + timedelta(seconds=59)
    assert tokens.verify(store, token) == "worker-1"
    assert last_used() == START
    clock.now = START + timedelta(seconds=60)
    assert tokens.verify(store, token) == "worker-1"
    assert last_used() == START + timedelta(seconds=60)
    clock.now = START + timedelta(minutes=5)
    assert tokens.verify(store, token[:-1] + "!") is None  # a refused call is not a use
    assert last_used() == START + timedelta(seconds=60)


def test_prefix_collision_draws_again(store: Store, monkeypatch: pytest.MonkeyPatch) -> None:
    drawn = iter(["torca_h_AAAA" + "a" * 39, "torca_h_AAAA" + "b" * 39, "torca_h_BBBB" + "c" * 39])
    monkeypatch.setattr(tokens, "new_token", lambda: next(drawn))
    first, _ = tokens.issue(store, "worker-1", "cli:octo-maintainer")
    second, row = tokens.issue(store, "worker-2", "cli:octo-maintainer")
    assert (first[:12], second[:12], row.host) == ("torca_h_AAAA", "torca_h_BBBB", "worker-2")
