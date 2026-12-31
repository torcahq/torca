"""``tickets_find`` and the short ``tickets_list``: filters, counts, pages and size."""

import importlib
import json
import sys
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any

import anyio
import pytest
from mcp import Client

from tests.support.queues import control_queue
from torca.control import queues as queues_control
from torca.mcp import server, tools
from torca.model import ItemState
from torca.store import Store

CONFIG = """
[publishers.github]
type = "github"

[tickets]
required_sections = ["Why"]

[projects.api]
repo = "https://example.org/example-org/api.git"
publisher = "github"

[projects.web]
repo = "https://example.org/example-org/web.git"
publisher = "github"
"""


@pytest.fixture(autouse=True)
def bridge(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    folder = tmp_path / "config"
    folder.mkdir()
    (folder / "torca.toml").write_text(CONFIG)
    monkeypatch.delenv("TORCA_CONFIG", raising=False)
    monkeypatch.delenv("TORCA_BRIDGE", raising=False)
    monkeypatch.setenv("TORCA_CONFIG_DIR", str(folder))
    monkeypatch.setenv("TORCA_DATA_DIR", str(tmp_path / "data"))


def session(check: Callable[[Client], Awaitable[None]]) -> None:
    async def main() -> None:
        async with Client(server.build()) as client:
            await check(client)

    anyio.run(main)


async def call(client: Client, name: str, arguments: dict[str, Any] | None = None) -> Any:
    result = await client.call_tool(name, arguments or {})
    assert not result.is_error, result.content
    return result.structured_content


async def refused(client: Client, name: str, arguments: dict[str, Any]) -> str:
    result = await client.call_tool(name, arguments)
    assert result.is_error
    return result.content[0].text  # type: ignore[union-attr]


def set_columns(store: Store, ticket_id: int, **columns: str) -> None:
    with store.transaction() as db:
        for name, value in columns.items():  # names are the test's own constants
            db.execute(f"UPDATE tickets SET {name} = ? WHERE id = ?", (value, ticket_id))  # noqa: S608


def add(store: Store, n: int, **keys: Any) -> int:
    branch = keys.pop("branch", None)
    row, _ = store.add_ticket(
        project=keys.pop("project", "api"),
        title=keys.pop("title", f"Ticket {n}"),
        created_by="test",
        state=keys.pop("state", ItemState.HELD),
        **keys,
    )
    if branch is not None:
        set_columns(store, row.id, branch=branch)
    return row.id


def find(**arguments: Any) -> dict[str, Any]:
    out: dict[str, Any] = {}

    async def check(client: Client) -> None:
        out.update(await call(client, "tickets_find", arguments))

    session(check)
    return out


def ids(page: dict[str, Any]) -> list[int]:
    return [t["id"] for t in page["tickets"]]


def test_the_default_answers_stay_small_with_thousands_of_tickets() -> None:
    store = Store.in_data_dir()
    long_title = "A very long title " * 100
    with store.transaction() as db:
        for n in range(3000):
            store.add_ticket(
                project="web" if n % 2 else "api",
                title=f"{long_title}{n}",
                created_by="test",
                state=ItemState.HELD,
                db=db,
            )
    found = find()
    assert found["total"] == 3000
    assert len(found["tickets"]) == 20
    assert len(json.dumps(found)) < 20_000
    out: dict[str, Any] = {}

    async def check(client: Client) -> None:
        out.update(await call(client, "tickets_list"))
        out["state"] = await call(client, "tickets_list", {"state": ["held"]})

    session(check)
    assert out["total"] == 3000
    assert len(out["tickets"]) == 20
    assert len(json.dumps(out)) < 20_000
    assert len(json.dumps(out["state"])) < 20_000


def test_a_row_has_the_same_fields_always() -> None:
    store = Store.in_data_dir()
    add(store, 1, external_ref="EXT-1", group="story-1", priority=70)
    add(store, 2)
    first, second = sorted(find()["tickets"], key=lambda t: t["id"])
    keys = {
        "id", "title", "state", "repo", "queue", "group", "external_ref", "priority",
        "pr_url", "updated_at", "delivers", "verdict",
    }  # fmt: skip
    assert set(first) == set(second) == keys
    assert first["external_ref"] == "EXT-1"
    assert first["group"] == "story-1"
    assert first["priority"] == 70
    assert second["external_ref"] is None
    assert second["pr_url"] is None
    assert second["repo"] == "api"


def test_each_filter_alone_and_two_together() -> None:
    store = Store.in_data_dir()
    a = add(store, 1, project="api", group="g1", external_ref="E1", batch="b1", branch="br1")
    b = add(store, 2, project="web", group="g1", state=ItemState.READY, batch="b2")
    c = add(store, 3, project="api", group="g2", state=ItemState.READY, external_ref="E3")
    assert sorted(ids(find(repo="api"))) == [a, c]
    assert sorted(ids(find(state=["ready"]))) == [b, c]
    assert sorted(ids(find(state=["ready", "held"]))) == [a, b, c]
    assert sorted(ids(find(group="g1"))) == [a, b]
    assert ids(find(external_ref="E3")) == [c]
    assert ids(find(branch="br1")) == [a]
    assert ids(find(batch="b2")) == [b]
    assert ids(find(repo="api", state=["ready"])) == [c]
    assert ids(find(group="g1", batch="b1")) == [a]
    assert find(group="g1", batch="b2", repo="api")["total"] == 0


def test_pull_request_by_url_or_number() -> None:
    store = Store.in_data_dir()
    a = add(store, 1, project="api")
    b = add(store, 2, project="web")
    url_a = "https://example.org/example-org/api/pull/12"
    url_b = "https://example.org/example-org/web/pull/12"
    set_columns(store, a, pr_url=url_a)
    set_columns(store, b, pr_url=url_b)
    assert ids(find(pr=url_a)) == [a]
    assert ids(find(pr=12, repo="web")) == [b]
    assert ids(find(pr="#12", repo="api")) == [a]
    assert find(pr=1, repo="api")["total"] == 0
    assert find(pr=112, repo="api")["total"] == 0

    async def check(client: Client) -> None:
        message = await refused(client, "tickets_find", {"pr": 12})
        assert "repo" in message

    session(check)


def test_pull_request_gitea_and_trailing_slash() -> None:
    store = Store.in_data_dir()
    a = add(store, 1, project="api")
    b = add(store, 2, project="web")
    c = add(store, 3, project="web")
    set_columns(store, a, pr_url="https://example.org/example-org/api/pulls/12")
    set_columns(store, b, pr_url="https://example.org/example-org/web/pulls/12/")
    set_columns(store, c, pr_url="https://example.org/example-org/web/merge_requests/13/")
    assert ids(find(pr=12, repo="api")) == [a]
    assert ids(find(pr=12, repo="web")) == [b]
    assert ids(find(pr=13, repo="web")) == [c]
    assert find(pr=2, repo="web")["total"] == 0
    assert ids(find(pr="https://example.org/example-org/web/pulls/12/")) == [b]
    assert ids(find(pr="https://example.org/example-org/web/pulls/12")) == [b]


def test_queue_filter_follows_the_queue_a_ticket_is_in() -> None:
    store = Store.in_data_dir()
    first = add(store, 1, project="api")
    second = add(store, 2, project="api")
    third = add(store, 3, project="web")
    queues_control.list_queues(None)  # opens the store: the default queue is made
    control_queue("fast", projects=["web"])
    control_queue("slow")
    queues_control.assign(None, "slow", tickets=[second])
    assert sorted(ids(find(queue="default"))) == [first]
    assert ids(find(queue="fast")) == [third]
    assert ids(find(queue="slow")) == [second]
    rows = {t["id"]: t["queue"] for t in find()["tickets"]}
    assert rows == {first: "default", second: "slow", third: "fast"}
    assert ids(find(queue="slow", repo="api")) == [second]
    assert find(queue="slow", repo="web")["total"] == 0


def test_queue_of_a_route_matches_the_queue_map(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    config = tmp_path / "config" / "torca.toml"
    config.write_text(
        CONFIG.replace(
            "[projects.web]", '[routes.default]\n\n[routes.fast]\n\n[projects.web]\nroute = "fast"'
        )
    )
    from torca import queue_store
    from torca.config.load import load_config

    store = Store.in_data_dir()
    plain = add(store, 1, project="api")
    routed = add(store, 2, project="web")
    own = add(store, 3, project="api", overrides={"route": "fast"})
    queues_control.list_queues(None)
    queue_store.ensure_route_queues(store, load_config(None))
    lookup = queue_store.queue_map(store, load_config(None))
    expected = {t.id: lookup.of(t).name for t in store.list_tickets()}
    assert expected[routed] == expected[own] == "fast"
    assert expected[plain] == "default"
    assert {t["id"]: t["queue"] for t in find()["tickets"]} == expected
    assert sorted(ids(find(queue="fast"))) == [routed, own]
    assert ids(find(queue="default")) == [plain]


def test_counts_ignore_the_state_filter() -> None:
    store = Store.in_data_dir()
    add(store, 1)
    add(store, 2)
    add(store, 3, state=ItemState.READY)
    add(store, 4, project="web", state=ItemState.READY)
    page = find(state=["ready"])
    assert page["total"] == 2
    assert page["counts"]["held"] == 2
    assert page["counts"]["ready"] == 2
    assert set(page["counts"]) == {s.value for s in ItemState}
    scoped = find(state=["ready"], repo="api")
    assert scoped["total"] == 1
    assert scoped["counts"]["ready"] == 1
    assert scoped["counts"]["held"] == 2
    assert scoped["counts"]["done"] == 0


def test_next_offset_walks_every_row_once_newest_change_first() -> None:
    store = Store.in_data_dir()
    made = [add(store, n) for n in range(25)]
    store.add_ticket_event(made[0], "comment", body="touched", dedup_key="c:0")
    seen: list[int] = []
    offset: int | None = 0
    pages = 0
    while offset is not None:
        page = find(limit=7, offset=offset)
        assert page["total"] == 25
        seen += ids(page)
        offset = page["next_offset"]
        pages += 1
    assert pages == 4
    assert sorted(seen) == sorted(made)
    assert len(seen) == len(set(seen))
    assert seen[0] == made[0]  # the ticket that changed last comes first
    assert find(limit=100)["next_offset"] is None
    assert find(offset=1000) == {
        **find(offset=1000),
        "tickets": [],
        "next_offset": None,
    }


def test_refusals_say_what_is_valid() -> None:
    store = Store.in_data_dir()
    add(store, 1)
    queues_control.list_queues(None)  # opens the store: the default queue is made

    async def check(client: Client) -> None:
        message = await refused(client, "tickets_find", {"state": ["nope"]})
        assert "valid states" in message
        assert "held" in message
        message = await refused(client, "tickets_find", {"repo": "nope"})
        assert "api" in message
        assert "web" in message
        message = await refused(client, "tickets_find", {"queue": "nope"})
        assert "default" in message
        for bad in ({"limit": 0}, {"limit": 101}, {"offset": -1}):
            message = await refused(client, "tickets_find", bad)
            assert "limit" in message or "offset" in message

    session(check)


def test_tickets_list_keeps_its_arguments() -> None:
    store = Store.in_data_dir()
    a = add(store, 1, batch="b1", priority=10)
    b = add(store, 2, batch="b1", priority=90)
    add(store, 3, batch="b2")

    async def check(client: Client) -> None:
        listed = await call(client, "tickets_list", {"batch": "b1", "project": "api"})
        assert [t["id"] for t in listed["tickets"]] == [b, a]  # by priority
        assert listed["total"] == 2
        one = await call(client, "tickets_list", {"limit": 1})
        assert len(one["tickets"]) == 1
        assert one["total"] == 3
        none = await call(client, "tickets_list", {"project": "gone"})
        assert none == {"total": 0, "tickets": []}
        assert "valid states" in await refused(client, "tickets_list", {"state": ["x"]})

    session(check)


def test_the_server_reports_the_version() -> None:
    from torca import __version__

    async def check(client: Client) -> None:
        assert client.server_info is not None
        assert client.server_info.version == __version__
        assert __version__ != ""

    session(check)


def test_a_tool_module_is_found_without_a_list(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    folder = tmp_path / "extra"
    folder.mkdir()
    (folder / "extra_probe.py").write_text(
        "def register(server, config_path):\n"
        "    @server.tool()\n"
        "    def probe_tool() -> str:\n"
        "        '''A tool of a test module.'''\n"
        "        return 'found'\n"
    )
    monkeypatch.setattr(tools, "__path__", [*tools.__path__, str(folder)])
    monkeypatch.delitem(sys.modules, f"{tools.__name__}.extra_probe", raising=False)
    importlib.invalidate_caches()

    async def check(client: Client) -> None:
        names = {t.name for t in (await client.list_tools()).tools}
        assert "probe_tool" in names
        assert "tickets_find" in names
        assert await call(client, "probe_tool") == {"result": "found"}

    session(check)
    monkeypatch.delitem(sys.modules, f"{tools.__name__}.extra_probe", raising=False)
