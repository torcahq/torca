"""What a ticket delivers (REPORT-STORE): the columns, the reports and ``after_pass``."""

import sqlite3
from pathlib import Path

import pytest

import torca.store as store_module
from torca.store import DB_NAME, Store
from torca.store_migrations import m0032_ticket_delivers


def _add(store: Store, title: str = "t", **kw: object) -> int:
    ticket, _ = store.add_ticket(project="p", title=title, created_by="cli:x", **kw)  # type: ignore[arg-type]
    return ticket.id


def test_the_migration_reads_old_tickets_as_changes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "old" / DB_NAME
    path.parent.mkdir()
    before = store_module.MIGRATIONS.index(m0032_ticket_delivers.STATEMENTS)
    with monkeypatch.context() as patch:
        patch.setattr(store_module, "MIGRATIONS", store_module.MIGRATIONS[:before])
        old = Store(path)
        first = _add(old, "one")
    upgraded = Store(path)
    ticket = upgraded.get_ticket(first)
    assert ticket is not None
    assert (ticket.delivers, ticket.from_ref, ticket.verdict, ticket.after_pass) == (
        "change",
        None,
        None,
        (),
    )
    assert upgraded.reports(first) == []
    db = sqlite3.connect(path)
    try:
        assert "ticket_reports" in {
            r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type = 'table'")
        }
    finally:
        db.close()


def test_add_report_is_idempotent_on_the_job_key(tmp_path: Path) -> None:
    store = Store(tmp_path / DB_NAME)
    tid = _add(store)
    kw = dict(run=1, commit="abc", from_ref="main", verdict=None, truncated=False)
    assert store.add_report(tid, job_key="j1", text="first", **kw) is True  # type: ignore[arg-type]
    assert store.add_report(tid, job_key="j1", text="again", **kw) is False  # type: ignore[arg-type]
    assert store.add_report(tid, job_key="j2", text="second", **kw) is True  # type: ignore[arg-type]
    assert [r.text for r in store.reports(tid)] == ["first", "second"]


def test_set_verdict_inside_a_transaction(tmp_path: Path) -> None:
    store = Store(tmp_path / DB_NAME)
    tid = _add(store, delivers="review", from_ref="main")
    with store.transaction() as db:
        store.set_verdict(db, tid, "block")
    ticket = store.get_ticket(tid)
    assert ticket is not None
    assert (ticket.delivers, ticket.from_ref, ticket.verdict) == ("review", "main", "block")


def test_after_pass_ids_are_also_in_after(tmp_path: Path) -> None:
    store = Store(tmp_path / DB_NAME)
    a, b = _add(store, "a"), _add(store, "b", delivers="review")
    tid = _add(store, "c", after=[a], after_pass=[b])
    ticket = store.get_ticket(tid)
    assert ticket is not None
    assert ticket.after_pass == (b,)
    assert ticket.after == (a, b)
