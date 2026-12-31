"""Queues for tests that need a queue with a name: a hand-over never makes one (QUEUE-WORDS)."""

import json
from typing import Any

from typer.testing import CliRunner, Result

from torca import queue_store
from torca.cli.main import app
from torca.control import queues as control
from torca.control.queues import QueueChangeView
from torca.store import Store


def handover_queue(store: Store, name: str, **settings: object) -> queue_store.Queue:
    """The live queue ``name``; made as a hand-over would make it (``origin`` ``handover``) when
    there is none."""
    try:
        return queue_store.find_queue(store, name)[0]
    except queue_store.QueueNotFound:
        pass
    made = queue_store.add_queue(store, name, actor="cli:test", **settings)  # type: ignore[arg-type]
    with store.transaction() as db:
        db.execute(
            "UPDATE queues SET origin = ? WHERE id = ?", (queue_store.HANDOVER, made.queue.id)
        )
    return queue_store.find_queue(store, name)[0]


def _rename(queue_id: str, name: str) -> None:
    """Give the queue a known name straight in the store: ``torca`` draws the names of queues."""
    store = control._open(None)[1]
    with store.transaction() as db:
        db.execute("UPDATE queues SET name = ? WHERE id = ?", (name, queue_id))


def cli_queue(name: str, *arguments: str) -> Result:
    """``torca queue add *arguments`` and then the name ``name`` for the queue it made."""
    result = CliRunner().invoke(app, ["--json", "queue", "add", *arguments])
    if result.exit_code == 0:
        _rename(json.loads(result.stdout)["queue"]["id"], name)
    return result


def control_queue(name: str, **kw: Any) -> QueueChangeView:
    """``control.add_queue(None, **kw)`` and then the name ``name`` for the queue it made."""
    view = control.add_queue(None, **kw)
    _rename(view.queue.id, name)
    return view
