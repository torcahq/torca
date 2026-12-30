"""The repository store (LEAN-REPOS-DB): the migration, the import, and one record per address."""

from __future__ import annotations

import threading
from datetime import UTC, datetime
from pathlib import Path

import pytest

from torca import repo_store
from torca import store as store_module
from torca.config.schema import TorcaConfig
from torca.repo_address import AddressError, parse, strip_credentials
from torca.store import Store

NOW = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
FILE = {
    "bridge": {"installation": "inst"},
    "publishers": {"github": {"type": "github"}},
    "projects": {
        "api": {
            "repo": "https://github.com/acme/api.git",
            "publisher": "github",
            "open_pr": False,
            "after_job": ["echo done"],
            "budget_usd": 3.0,
            "context_repos": [{"url": "https://github.com/acme/lib", "dest": "lib"}],
        }
    },
}


def config() -> TorcaConfig:
    made = TorcaConfig.model_validate(FILE)
    made.keep_file_projects()
    return made


def test_the_old_store_works_on_after_the_migration(tmp_path: Path) -> None:
    """A store of the version before (written in SQL) keeps its tickets and queue assignment."""
    original = store_module.MIGRATIONS
    store_module.MIGRATIONS = original[:27]
    try:
        old = Store(tmp_path / "torca.db", clock=lambda: NOW)
    finally:
        store_module.MIGRATIONS = original
    with old.transaction() as db:
        assert db.execute("SELECT name FROM sqlite_master WHERE name = 'repos'").fetchone() is None
        db.execute(
            "INSERT INTO tickets (project, title, body, labels_json, priority, state,"
            " created_by, created_at, updated_at) VALUES"
            " ('api', 'T', '', '[]', 50, 'ready', 'me', '2026-06-01T00:00:00+00:00',"
            " '2026-06-01T00:00:00+00:00')"
        )
    store = Store(tmp_path / "torca.db", clock=lambda: NOW)
    cfg = config()
    assert repo_store.ensure_imported(store, cfg) is True
    assert repo_store.ensure_imported(store, cfg) is False
    with store.read() as db:
        [entry] = repo_store.rows(db)
        events = db.execute("SELECT COUNT(*) FROM repo_events").fetchone()[0]
    assert (entry.name, entry.how) == ("api", "file")
    assert entry.settings["after_job"] == ["echo done"]
    assert entry.settings["budget_usd"] == 3.0
    assert entry.settings["context_repos"] == [
        {"url": "https://github.com/acme/lib", "dest": "lib"}
    ]
    # Unset meant main in the version before: what worked here keeps its branch.
    kept = {**cfg.file_projects["api"].model_dump(), "base_branch": "main"}
    assert cfg.projects["api"].model_dump() == kept
    assert [t.project for t in store.list_tickets()] == ["api"]
    repo_store.ensure_imported(store, cfg)
    with store.read() as db:
        assert db.execute("SELECT COUNT(*) FROM repo_events").fetchone()[0] == events


def test_a_new_bridge_keeps_an_unset_base_branch_unset(tmp_path: Path) -> None:
    cfg = config()
    repo_store.ensure_imported(Store(tmp_path / "torca.db", clock=lambda: NOW), cfg)
    assert cfg.projects["api"].base_branch is None


def test_file_and_store_that_differ_warn_and_the_store_wins(tmp_path: Path) -> None:
    store = Store(tmp_path / "torca.db", clock=lambda: NOW)
    cfg = config()
    repo_store.ensure_imported(store, cfg)
    repo_store.set_values(store, cfg, "api", {"base_branch": "trunk"}, actor="me")
    again = config()
    repo_store.ensure_imported(store, again)
    assert again.projects["api"].base_branch == "trunk"
    warning = repo_store.file_warnings(again)
    assert "can be deleted" in warning[0]
    assert warning[1] == "api: the store has another value of base_branch"


def test_the_same_address_is_one_record_even_at_once(tmp_path: Path) -> None:
    store = Store(tmp_path / "torca.db", clock=lambda: NOW)
    cfg = TorcaConfig.model_validate({"publishers": {"github": {"type": "github"}}})
    spellings = [
        "https://github.com/acme/web",
        "https://GITHUB.com/acme/web.git",
        "git@github.com:acme/web.git",
        "https://github.com/acme/web/",
        "ssh://git@github.com/acme/web",
        "acme/web",
    ]
    names: list[str] = []
    problems: list[BaseException] = []

    def register(text: str) -> None:
        try:
            with store.transaction() as db:
                names.append(repo_store.register_in(db, cfg, text, actor="me", at=NOW)[0])
        except BaseException as error:
            problems.append(error)

    threads = [threading.Thread(target=register, args=(s,)) for s in spellings]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert not problems
    assert set(names) == {"web"}
    with store.read() as db:
        assert len(repo_store.rows(db)) == 1


def test_a_ticket_cannot_set_what_runs_a_command(tmp_path: Path) -> None:
    store = Store(tmp_path / "torca.db", clock=lambda: NOW)
    cfg = config()
    repo_store.ensure_imported(store, cfg)
    for key in sorted(repo_store.OPERATOR_ONLY):
        with pytest.raises(repo_store.RepoError, match=key):
            repo_store.set_values(store, cfg, "api", {key: "x"}, actor="web", operator=False)
    changed = repo_store.set_values(store, cfg, "api", {"after_job": ["make"]}, actor="op")
    assert changed == {"after_job": {"old": ["echo done"], "new": ["make"]}}


@pytest.mark.parametrize(
    "text",
    [
        "file:///x/y",
        "ext::sh -c x",
        "/a/b",
        "-x/y",
        "https://u:p@github.com/a/b",
        "https://u@github.com/a/b",
        "ssh://a:b@github.com/o/n",
        "x",
    ],
)
def test_refused_addresses_never_repeat_the_credential(text: str) -> None:
    with pytest.raises(AddressError) as error:
        parse(text)
    assert "u:p" not in str(error.value)
    assert "hunter" not in str(error.value)


def test_strip_credentials() -> None:
    assert strip_credentials("https://me:pw@github.com/a/b.git") == "https://github.com/a/b.git"
    assert strip_credentials("https://tok@github.com/a/b") == "https://github.com/a/b"
    assert strip_credentials("git@github.com:a/b") == "git@github.com:a/b"
