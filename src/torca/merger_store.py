"""The merger's state in the Bridge store (``docs/merger.md``): tables ``merger_lanes``,
``merger_entries``, ``merger_runs`` and ``merger_causes``.

Reading is plain: one query, typed rows (:class:`Lane`, :class:`Entry`, :class:`Run`,
:class:`Cause`). Writing goes through :func:`save_lane`, :func:`save_entry`, :func:`save_run` and
:func:`save_cause` only (or their ``write_*`` forms inside a transaction that is already open).
Each of them, in one :meth:`torca.store.Store.transaction`:

1. looks for the event's dedup key, ``merger:<project>:<subject>:<what>:<discriminator>``. When it
   was used before, the change was already made: nothing is checked or written, and the stored row
   comes back with ``written = False``, whatever state it has reached since. A pass that repeats
   its decisions after a crash therefore never fails on its own earlier work;
2. checks the change of state against :mod:`torca.merger_model` (a new row against the
   ``*_STARTS``), and refuses a copy that is older than the stored row (:class:`StaleRowError`:
   its ``event_id`` is not the row's), so a pass never undoes a pause or a hold a person set
   meanwhile. The caller reads the row again and decides again;
3. writes the event ``merger.<what>``;
4. writes the row, with ``event_id`` naming that event (the column is ``NOT NULL`` and a foreign
   key, so a row without its event cannot be stored).

The discriminator is the caller's: a pause needs one that differs from the pause before it (its
time), a new run the run's own key.

Text that comes from outside (titles, branch names, reasons, test output, failing test names) is
redacted and cut before it is stored; it is only ever treated as text.
"""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field, fields, replace
from datetime import UTC, datetime
from enum import StrEnum

from pydantic import BaseModel, ConfigDict

from torca.forges import outside_text
from torca.merger_model import (
    CAUSE_STARTS,
    ENTRY_STARTS,
    LANE_STARTS,
    RUN_STARTS,
    CauseClosedAs,
    CauseState,
    EntryKind,
    EntryState,
    LaneState,
    MergerEventType,
    RunKind,
    RunState,
    check_cause_transition,
    check_entry_transition,
    check_lane_transition,
    check_run_transition,
    check_start,
    dedup_key,
    protected_branch,
)
from torca.redact import redact
from torca.store import Store

__all__ = [
    "BY_PERSON",
    "FINAL_CAUSE_STATES",
    "FINAL_ENTRY_STATES",
    "FINAL_RUN_STATES",
    "MAX_FAILING",
    "MAX_OUTPUT_TAIL",
    "MAX_TITLE",
    "Cause",
    "Entry",
    "EventValue",
    "Lane",
    "MergerEvent",
    "MergerStoreError",
    "PassHealth",
    "Proof",
    "PullFiles",
    "Recent",
    "Run",
    "Saved",
    "StaleRowError",
    "cause_runs",
    "causes",
    "causes_since",
    "closed_causes",
    "entries",
    "entries_in",
    "entry_by_pr",
    "entry_counts",
    "find_cause",
    "find_entry",
    "find_lane",
    "find_run",
    "get_cause",
    "get_entry",
    "get_lane",
    "get_run",
    "lanes",
    "merged_count",
    "merged_since",
    "newest_runs",
    "open_cause",
    "pass_health",
    "pull_files",
    "recent",
    "run_by_job_key",
    "run_counts",
    "runs",
    "runs_in",
    "runs_since",
    "save_cause",
    "save_entry",
    "save_lane",
    "save_pass_health",
    "save_pull_files",
    "save_run",
    "stamp",
    "write_cause",
    "write_entry",
    "write_lane",
    "write_run",
]

BY_PERSON = "person"
"""``by`` in the data of a ``merger.merged`` event: a person merged it on the forge."""
MAX_TITLE = 300
MAX_OUTPUT_TAIL = 8 * 1024
"""Bytes of UTF-8 kept of a run's output: the end of it."""
MAX_FAILING = 50
_MAX_TEXT = 300
"""Characters kept of any other outside text: a branch name, a reason, a failing test's name."""

type EventValue = str | int | float | bool | None
"""A value of an event's ``data``: ids, counts, states, commit ids and short texts."""


class MergerStoreError(ValueError):
    """A change the merger's tables do not allow (other than a state transition)."""


class StaleRowError(MergerStoreError):
    """The row was changed after the caller read it: read it again and decide again."""


def _check_fresh(what: str, old: int | None, seen: int | None) -> None:
    """Refuse to write from a copy that is not the stored row's last version.

    A write stores the whole row, so an old copy would undo what someone else wrote since: a
    person's pause, for example, by a pass that read the lane before it."""
    if old != seen:
        raise StaleRowError(f"{what} was changed since it was read: read it again")


class Proof(BaseModel):
    """The test proof of a pull request's head commit (``proof_json`` of an entry)."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    job_key: str
    commit: str
    commands_digest: str
    passed: int
    host: str
    at: datetime


@dataclass(frozen=True, slots=True)
class MergerEvent:
    """The event of one change. ``subject`` names the row (``lane``, ``pr:<n>``, ``run:<id>``,
    ``cause:<id>``; the store fills it in when empty); ``discriminator`` makes this change of that
    subject unique (a head commit, a run's tries, a count): a second change with the same key is
    the same change and writes nothing."""

    what: MergerEventType
    discriminator: str
    data: Mapping[str, EventValue] = field(default_factory=dict)
    subject: str = ""
    ticket_id: int | None = None
    """The ticket of the event; an entry's own ``ticket_id`` when left unset."""


@dataclass(frozen=True, slots=True)
class Lane:
    """One row of ``merger_lanes``: a project's base branch."""

    project: str
    state: LaneState
    paused: bool = False
    paused_by: str | None = None
    paused_at: datetime | None = None
    pause_reason: str | None = None
    head_sha: str | None = None
    head_seen_at: datetime | None = None
    green_sha: str | None = None
    green_at: datetime | None = None
    api_remaining: int | None = None
    api_limit: int | None = None
    api_resets_at: datetime | None = None
    last_round_at: datetime | None = None
    updated_at: datetime | None = None
    event_id: int | None = None


@dataclass(frozen=True, slots=True)
class Entry:
    """One row of ``merger_entries``: a pull request. ``id`` None: not stored yet."""

    project: str
    pr_number: int
    pr_url: str
    title: str
    author: str
    kind: EntryKind
    head_branch: str
    head_sha: str
    base: str
    state: EntryState
    first_seen_at: datetime
    reason: str = ""
    ticket_id: int | None = None
    proof: Proof | None = None
    ready_at: datetime | None = None
    merged_at: datetime | None = None
    merge_sha: str | None = None
    landed_at: datetime | None = None
    held_by: str | None = None
    held_at: datetime | None = None
    cause_id: int | None = None
    detail: str = ""
    """More about ``reason``: the first held files of ``changes held paths``."""
    paths_released_sha: str | None = None
    """The head commit a person let merge although it changes held paths (``hold_paths``)."""
    paths_released_by: str | None = None
    paths_released_at: datetime | None = None
    id: int | None = None
    updated_at: datetime | None = None
    event_id: int | None = None


@dataclass(frozen=True, slots=True)
class PullFiles:
    """One row of ``merger_pull_files``: the changed files of a pull request's head, read once.
    ``paths`` None: the forge could not list them."""

    project: str
    pr_number: int
    head_sha: str
    base: str
    paths: tuple[str, ...] | None
    complete: bool
    read_at: datetime


@dataclass(frozen=True, slots=True)
class PassHealth:
    """One row of ``merger_passes``: whether the merger of a project still runs (MERGER-STUCK).

    ``failing_since`` None: the last pass ended well (or none ran). ``reason``: why the last
    pass failed, redacted and cut. ``quiet_until``: not reported as stuck before then (a rate
    limit with a known end). ``stuck_noticed_at``: the ``merger_stuck`` notice of this failure
    period was sent."""

    project: str
    last_good_at: datetime | None = None
    failing_since: datetime | None = None
    failures: int = 0
    reason: str = ""
    quiet_until: datetime | None = None
    stuck_noticed_at: datetime | None = None
    updated_at: datetime | None = None


@dataclass(frozen=True, slots=True)
class Run:
    """One row of ``merger_runs``: a test run of one commit. ``id`` None: not stored yet."""

    project: str
    kind: RunKind
    sha: str
    state: RunState
    queued_at: datetime
    tries: int = 1
    green_sha: str | None = None
    covers: int = 0
    entry_ids: tuple[int, ...] | None = None
    """The merged entries whose merge ``sha`` contains: only these are landed by its pass."""
    job_key: str | None = None
    host: str | None = None
    signature: str | None = None
    failing: tuple[str, ...] | None = None
    output_tail: str | None = None
    cause_id: int | None = None
    started_at: datetime | None = None
    finished_at: datetime | None = None
    id: int | None = None
    updated_at: datetime | None = None
    event_id: int | None = None


@dataclass(frozen=True, slots=True)
class Cause:
    """One row of ``merger_causes``: a thing that broke the base. ``id`` None: not stored yet."""

    project: str
    signature: str
    state: CauseState
    opened_at: datetime
    closed_as: CauseClosedAs | None = None
    first_run_id: int | None = None
    red_sha: str | None = None
    green_sha: str | None = None
    culprit_entry_id: int | None = None
    culprit_sha: str | None = None
    fix_attempts: int = 0
    fix_ticket_id: int | None = None
    closed_at: datetime | None = None
    needs_you_reason: str | None = None
    id: int | None = None
    updated_at: datetime | None = None
    event_id: int | None = None


type Row = Lane | Entry | Run | Cause


@dataclass(frozen=True, slots=True)
class Saved[R: Row]:
    """What a ``save_*`` left: the row as stored, and whether this call wrote it."""

    row: R
    written: bool


# ------------------------------------------------------------------------------------- text


def stamp(when: datetime) -> str:
    """``when`` as the store writes times; it sorts as text."""
    if when.tzinfo is None:
        raise ValueError("times must carry a time zone")
    return when.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _time(text: str | None) -> datetime | None:
    return None if text is None else datetime.fromisoformat(text)


def _when(text: str) -> datetime:
    return datetime.fromisoformat(text)


def _cut(text: str, limit: int = _MAX_TEXT) -> str:
    """``text`` redacted, made one line without control characters, cut to ``limit``."""
    return outside_text(text, limit)


def _cut_or_none(text: str | None) -> str | None:
    return None if text is None else _cut(text)


def _tail(text: str) -> str:
    """The end of ``text``, redacted, at most :data:`MAX_OUTPUT_TAIL` bytes of UTF-8."""
    data = redact(text).encode("utf-8")
    if len(data) <= MAX_OUTPUT_TAIL:
        return data.decode("utf-8")
    return data[-MAX_OUTPUT_TAIL:].decode("utf-8", errors="ignore")


def _sql(value: object) -> object:
    if isinstance(value, datetime):
        return stamp(value)
    if isinstance(value, StrEnum):
        return value.value
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, Proof):
        return value.model_dump_json()
    if isinstance(value, tuple):
        return json.dumps(list(value))
    return value


_COLUMN = {"proof": "proof_json", "failing": "failing_json", "entry_ids": "entry_ids_json"}


def _columns(row: Row) -> dict[str, object]:
    return {_COLUMN.get(f.name, f.name): _sql(getattr(row, f.name)) for f in fields(row)}


# ------------------------------------------------------------------------------------- rows


def _lane(r: sqlite3.Row) -> Lane:
    return Lane(
        project=r["project"],
        state=LaneState(r["state"]),
        paused=bool(r["paused"]),
        paused_by=r["paused_by"],
        paused_at=_time(r["paused_at"]),
        pause_reason=r["pause_reason"],
        head_sha=r["head_sha"],
        head_seen_at=_time(r["head_seen_at"]),
        green_sha=r["green_sha"],
        green_at=_time(r["green_at"]),
        api_remaining=r["api_remaining"],
        api_limit=r["api_limit"],
        api_resets_at=_time(r["api_resets_at"]),
        last_round_at=_time(r["last_round_at"]),
        updated_at=_time(r["updated_at"]),
        event_id=r["event_id"],
    )


def _entry(r: sqlite3.Row) -> Entry:
    proof = r["proof_json"]
    return Entry(
        id=r["id"],
        project=r["project"],
        pr_number=r["pr_number"],
        pr_url=r["pr_url"],
        title=r["title"],
        author=r["author"],
        ticket_id=r["ticket_id"],
        kind=EntryKind(r["kind"]),
        head_branch=r["head_branch"],
        head_sha=r["head_sha"],
        base=r["base"],
        state=EntryState(r["state"]),
        reason=r["reason"],
        proof=None if proof is None else Proof.model_validate_json(proof),
        first_seen_at=_when(r["first_seen_at"]),
        ready_at=_time(r["ready_at"]),
        merged_at=_time(r["merged_at"]),
        merge_sha=r["merge_sha"],
        landed_at=_time(r["landed_at"]),
        held_by=r["held_by"],
        held_at=_time(r["held_at"]),
        cause_id=r["cause_id"],
        detail=r["detail"],
        paths_released_sha=r["paths_released_sha"],
        paths_released_by=r["paths_released_by"],
        paths_released_at=_time(r["paths_released_at"]),
        updated_at=_time(r["updated_at"]),
        event_id=r["event_id"],
    )


def _failing(text: str | None) -> tuple[str, ...] | None:
    if text is None:
        return None
    names = json.loads(text)
    if not isinstance(names, list):
        raise MergerStoreError("failing_json is not a list")
    return tuple(str(name) for name in names)


def _entry_ids(text: str | None) -> tuple[int, ...] | None:
    if text is None:
        return None
    ids = json.loads(text)
    if not isinstance(ids, list) or not all(isinstance(i, int) for i in ids):
        raise MergerStoreError("entry_ids_json is not a list of ids")
    return tuple(ids)


def _run(r: sqlite3.Row) -> Run:
    return Run(
        id=r["id"],
        project=r["project"],
        kind=RunKind(r["kind"]),
        sha=r["sha"],
        green_sha=r["green_sha"],
        covers=r["covers"],
        entry_ids=_entry_ids(r["entry_ids_json"]),
        state=RunState(r["state"]),
        job_key=r["job_key"],
        host=r["host"],
        tries=r["tries"],
        signature=r["signature"],
        failing=_failing(r["failing_json"]),
        output_tail=r["output_tail"],
        cause_id=r["cause_id"],
        queued_at=_when(r["queued_at"]),
        started_at=_time(r["started_at"]),
        finished_at=_time(r["finished_at"]),
        updated_at=_time(r["updated_at"]),
        event_id=r["event_id"],
    )


def _cause(r: sqlite3.Row) -> Cause:
    closed_as = r["closed_as"]
    return Cause(
        id=r["id"],
        project=r["project"],
        signature=r["signature"],
        state=CauseState(r["state"]),
        closed_as=None if closed_as is None else CauseClosedAs(closed_as),
        first_run_id=r["first_run_id"],
        red_sha=r["red_sha"],
        green_sha=r["green_sha"],
        culprit_entry_id=r["culprit_entry_id"],
        culprit_sha=r["culprit_sha"],
        fix_attempts=r["fix_attempts"],
        fix_ticket_id=r["fix_ticket_id"],
        opened_at=_when(r["opened_at"]),
        closed_at=_time(r["closed_at"]),
        needs_you_reason=r["needs_you_reason"],
        updated_at=_time(r["updated_at"]),
        event_id=r["event_id"],
    )


# ------------------------------------------------------------------------------------- reads


def find_lane(db: sqlite3.Connection, project: str) -> Lane | None:
    row = db.execute("SELECT * FROM merger_lanes WHERE project = ?", (project,)).fetchone()
    return None if row is None else _lane(row)


def find_entry(db: sqlite3.Connection, entry_id: int) -> Entry | None:
    row = db.execute("SELECT * FROM merger_entries WHERE id = ?", (entry_id,)).fetchone()
    return None if row is None else _entry(row)


def find_run(db: sqlite3.Connection, run_id: int) -> Run | None:
    row = db.execute("SELECT * FROM merger_runs WHERE id = ?", (run_id,)).fetchone()
    return None if row is None else _run(row)


def find_cause(db: sqlite3.Connection, cause_id: int) -> Cause | None:
    row = db.execute("SELECT * FROM merger_causes WHERE id = ?", (cause_id,)).fetchone()
    return None if row is None else _cause(row)


def _entry_by_pr(db: sqlite3.Connection, project: str, pr_number: int) -> Entry | None:
    row = db.execute(
        "SELECT * FROM merger_entries WHERE project = ? AND pr_number = ?", (project, pr_number)
    ).fetchone()
    return None if row is None else _entry(row)


def _run_by_key(db: sqlite3.Connection, run: Run) -> Run | None:
    row = db.execute(
        "SELECT * FROM merger_runs WHERE project = ? AND kind = ? AND sha = ? AND tries = ?",
        (run.project, run.kind.value, run.sha, run.tries),
    ).fetchone()
    return None if row is None else _run(row)


def _open_cause(db: sqlite3.Connection, project: str, signature: str) -> Cause | None:
    row = db.execute(
        "SELECT * FROM merger_causes WHERE project = ? AND signature = ? AND state != 'closed'",
        (project, signature),
    ).fetchone()
    return None if row is None else _cause(row)


def _last_cause(db: sqlite3.Connection, project: str, signature: str) -> Cause | None:
    """The newest cause with ``signature``, closed or not."""
    row = db.execute(
        "SELECT * FROM merger_causes WHERE project = ? AND signature = ? ORDER BY id DESC LIMIT 1",
        (project, signature),
    ).fetchone()
    return None if row is None else _cause(row)


def get_lane(store: Store, project: str) -> Lane | None:
    with store.read() as db:
        return find_lane(db, project)


def lanes(store: Store) -> list[Lane]:
    """Every lane, by project."""
    with store.read() as db:
        return [_lane(r) for r in db.execute("SELECT * FROM merger_lanes ORDER BY project")]


def get_entry(store: Store, entry_id: int) -> Entry | None:
    with store.read() as db:
        return find_entry(db, entry_id)


def entry_by_pr(store: Store, project: str, pr_number: int) -> Entry | None:
    with store.read() as db:
        return _entry_by_pr(db, project, pr_number)


def pull_files(store: Store, project: str, pr_number: int) -> PullFiles | None:
    """The stored file list of a pull request (of the head it was read for), if any."""
    with store.read() as db:
        r = db.execute(
            "SELECT * FROM merger_pull_files WHERE project = ? AND pr_number = ?",
            (project, pr_number),
        ).fetchone()
    if r is None:
        return None
    text = r["paths_json"]
    paths = None if text is None else json.loads(text)
    if paths is not None and not (
        isinstance(paths, list) and all(isinstance(p, str) for p in paths)
    ):
        raise MergerStoreError("paths_json is not a list of paths")
    return PullFiles(
        project=r["project"],
        pr_number=r["pr_number"],
        head_sha=r["head_sha"],
        base=r["base"],
        paths=None if paths is None else tuple(paths),
        complete=bool(r["complete"]),
        read_at=_when(r["read_at"]),
    )


def save_pull_files(store: Store, files: PullFiles) -> None:
    """Keep ``files`` as the file list of its pull request (it replaces one of an older head).
    A cache of what the forge said, not a state: no event."""
    paths = None if files.paths is None else json.dumps(list(files.paths))
    with store.transaction() as db:
        db.execute(
            "INSERT INTO merger_pull_files (project, pr_number, head_sha, base, paths_json,"
            " complete, read_at) VALUES (?, ?, ?, ?, ?, ?, ?) ON CONFLICT (project, pr_number)"
            " DO UPDATE SET head_sha = excluded.head_sha, base = excluded.base,"
            " paths_json = excluded.paths_json, complete = excluded.complete,"
            " read_at = excluded.read_at",
            (
                files.project,
                files.pr_number,
                files.head_sha,
                files.base,
                paths,
                int(files.complete),
                stamp(files.read_at),
            ),
        )


def pass_health(store: Store, project: str) -> PassHealth | None:
    """The pass row of ``project``; None before its first pass."""
    with store.read() as db:
        r = db.execute("SELECT * FROM merger_passes WHERE project = ?", (project,)).fetchone()
    if r is None:
        return None

    def at(key: str) -> datetime | None:
        return None if r[key] is None else _when(r[key])

    return PassHealth(
        project=r["project"],
        last_good_at=at("last_good_at"),
        failing_since=at("failing_since"),
        failures=int(r["failures"]),
        reason=r["reason"],
        quiet_until=at("quiet_until"),
        stuck_noticed_at=at("stuck_noticed_at"),
        updated_at=at("updated_at"),
    )


def save_pass_health(store: Store, health: PassHealth, now: datetime) -> None:
    """Keep ``health`` as the pass row of its project. A record of the passes, not a state of
    the merger: no event."""

    def text(when: datetime | None) -> str | None:
        return None if when is None else stamp(when)

    with store.transaction() as db:
        db.execute(
            "INSERT INTO merger_passes (project, last_good_at, failing_since, failures, reason,"
            " quiet_until, stuck_noticed_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)"
            " ON CONFLICT (project) DO UPDATE SET last_good_at = excluded.last_good_at,"
            " failing_since = excluded.failing_since, failures = excluded.failures,"
            " reason = excluded.reason, quiet_until = excluded.quiet_until,"
            " stuck_noticed_at = excluded.stuck_noticed_at, updated_at = excluded.updated_at",
            (
                health.project,
                text(health.last_good_at),
                text(health.failing_since),
                health.failures,
                _cut(health.reason, 300),
                text(health.quiet_until),
                text(health.stuck_noticed_at),
                stamp(now),
            ),
        )


def _states(states: Sequence[StrEnum] | None) -> tuple[str, list[str]]:
    if states is None:
        return "", []
    marks = ", ".join("?" for _ in states)
    return f" AND state IN ({marks})", [s.value for s in states]


def entries(store: Store, project: str, states: Sequence[EntryState] | None = None) -> list[Entry]:
    """The entries of ``project`` (of ``states`` only, when given), by pull request number."""
    where, params = _states(states)
    with store.read() as db:
        rows = db.execute(
            f"SELECT * FROM merger_entries WHERE project = ?{where} ORDER BY pr_number",  # noqa: S608 - placeholders only
            (project, *params),
        ).fetchall()
    return [_entry(r) for r in rows]


def entries_in(
    db: sqlite3.Connection, project: str, states: Sequence[EntryState] | None = None
) -> list[Entry]:
    """:func:`entries` inside an open transaction."""
    where, params = _states(states)
    rows = db.execute(
        f"SELECT * FROM merger_entries WHERE project = ?{where} ORDER BY pr_number",  # noqa: S608 - placeholders only
        (project, *params),
    ).fetchall()
    return [_entry(r) for r in rows]


def get_run(store: Store, run_id: int) -> Run | None:
    with store.read() as db:
        return find_run(db, run_id)


def run_by_job_key(store: Store, job_key: str) -> Run | None:
    with store.read() as db:
        row = db.execute("SELECT * FROM merger_runs WHERE job_key = ?", (job_key,)).fetchone()
    return None if row is None else _run(row)


def runs(store: Store, project: str, states: Sequence[RunState] | None = None) -> list[Run]:
    """The runs of ``project`` (of ``states`` only, when given), oldest first."""
    where, params = _states(states)
    with store.read() as db:
        rows = db.execute(
            f"SELECT * FROM merger_runs WHERE project = ?{where} ORDER BY id",  # noqa: S608 - placeholders only
            (project, *params),
        ).fetchall()
    return [_run(r) for r in rows]


def runs_in(
    db: sqlite3.Connection, project: str, states: Sequence[RunState] | None = None
) -> list[Run]:
    """:func:`runs` inside an open transaction."""
    where, params = _states(states)
    rows = db.execute(
        f"SELECT * FROM merger_runs WHERE project = ?{where} ORDER BY id",  # noqa: S608 - placeholders only
        (project, *params),
    ).fetchall()
    return [_run(r) for r in rows]


def get_cause(store: Store, cause_id: int) -> Cause | None:
    with store.read() as db:
        return find_cause(db, cause_id)


def open_cause(store: Store, project: str, signature: str) -> Cause | None:
    """The cause of ``project`` with ``signature`` that is not closed (there is at most one)."""
    with store.read() as db:
        return _open_cause(db, project, signature)


def causes(store: Store, project: str, *, open_only: bool = False) -> list[Cause]:
    """The causes of ``project``, oldest first."""
    tail = " AND state != 'closed'" if open_only else ""
    with store.read() as db:
        rows = db.execute(
            f"SELECT * FROM merger_causes WHERE project = ?{tail} ORDER BY id",  # noqa: S608 - fixed text
            (project,),
        ).fetchall()
    return [_cause(r) for r in rows]


def closed_causes(store: Store, project: str, limit: int) -> list[Cause]:
    """The newest ``limit`` closed causes of ``project``, newest first."""
    with store.read() as db:
        rows = db.execute(
            "SELECT * FROM merger_causes WHERE project = ? AND state = 'closed'"
            " ORDER BY id DESC LIMIT ?",
            (project, max(limit, 0)),
        ).fetchall()
    return [_cause(r) for r in rows]


def cause_runs(store: Store, cause_id: int, limit: int) -> list[Run]:
    """The newest ``limit`` runs attached to cause ``cause_id``, newest first."""
    with store.read() as db:
        rows = db.execute(
            "SELECT * FROM merger_runs WHERE cause_id = ? ORDER BY id DESC LIMIT ?",
            (cause_id, max(limit, 0)),
        ).fetchall()
    return [_run(r) for r in rows]


def causes_since(db: sqlite3.Connection, project: str, since: datetime | None) -> list[Cause]:
    """The causes of ``project`` opened at or after ``since`` (None: all), oldest first, inside
    an open transaction."""
    rows = db.execute(
        "SELECT * FROM merger_causes WHERE project = ? AND opened_at >= ? ORDER BY id",
        (project, stamp(since) if since is not None else ""),
    ).fetchall()
    return [_cause(r) for r in rows]


def entry_counts(store: Store, project: str) -> dict[EntryState, int]:
    """How many entries of ``project`` are in each state (states without one are left out)."""
    with store.read() as db:
        rows = db.execute(
            "SELECT state, COUNT(*) AS n FROM merger_entries WHERE project = ? GROUP BY state",
            (project,),
        ).fetchall()
    return {EntryState(r["state"]): int(r["n"]) for r in rows}


def merged_count(store: Store, project: str) -> int:
    """How many pull requests of ``project`` were ever merged."""
    with store.read() as db:
        row = db.execute(
            "SELECT COUNT(*) AS n FROM merger_entries WHERE project = ? AND merged_at IS NOT NULL",
            (project,),
        ).fetchone()
    return int(row["n"])


def merged_since(store: Store, project: str, since: datetime) -> list[Entry]:
    """The entries of ``project`` merged at or after ``since``, by pull request number."""
    with store.read() as db:
        rows = db.execute(
            "SELECT * FROM merger_entries WHERE project = ? AND merged_at >= ? ORDER BY pr_number",
            (project, stamp(since)),
        ).fetchall()
    return [_entry(r) for r in rows]


def run_counts(store: Store, project: str) -> dict[tuple[RunKind, RunState], int]:
    """How many runs of ``project`` there are per kind and state."""
    with store.read() as db:
        rows = db.execute(
            "SELECT kind, state, COUNT(*) AS n FROM merger_runs WHERE project = ?"
            " GROUP BY kind, state",
            (project,),
        ).fetchall()
    return {(RunKind(r["kind"]), RunState(r["state"])): int(r["n"]) for r in rows}


def runs_since(store: Store, project: str, since: datetime) -> list[Run]:
    """The runs of ``project`` that finished at or after ``since``, oldest first."""
    with store.read() as db:
        rows = db.execute(
            "SELECT * FROM merger_runs WHERE project = ? AND finished_at >= ? ORDER BY id",
            (project, stamp(since)),
        ).fetchall()
    return [_run(r) for r in rows]


def newest_runs(store: Store, project: str, limit: int) -> list[Run]:
    """The newest ``limit`` runs of ``project``, newest first."""
    with store.read() as db:
        rows = db.execute(
            "SELECT * FROM merger_runs WHERE project = ? ORDER BY id DESC LIMIT ?",
            (project, max(limit, 0)),
        ).fetchall()
    return [_run(r) for r in rows]


FINAL_ENTRY_STATES = frozenset({EntryState.LANDED, EntryState.REVERTED, EntryState.CLOSED})
FINAL_RUN_STATES = frozenset(set(RunState) - {RunState.QUEUED, RunState.RUNNING})
FINAL_CAUSE_STATES = frozenset({CauseState.CLOSED})


def _recent(
    db: sqlite3.Connection,
    table: str,
    order: str,
    project: str,
    final: frozenset[StrEnum],
    since: datetime,
) -> list[sqlite3.Row]:
    marks = ", ".join("?" for _ in final)
    return db.execute(
        f"SELECT * FROM {table} WHERE project = ?"  # noqa: S608 - fixed names, placeholders only
        f" AND (state NOT IN ({marks}) OR updated_at >= ?) ORDER BY {order}",
        (project, *sorted(s.value for s in final), stamp(since)),
    ).fetchall()


@dataclass(frozen=True, slots=True)
class Recent:
    """The rows of one lane that are not final, and those that became final at or after a time."""

    entries: list[Entry]
    runs: list[Run]
    causes: list[Cause]


def recent(store: Store, project: str, since: datetime) -> Recent:
    """The entries, runs and causes of ``project`` that are not final, or were last written at or
    after ``since``: a row's ``updated_at`` is when it became final, or later (a failed run that
    turns out flaky). One read transaction, so the three agree."""
    with store.read() as db:
        return Recent(
            entries=[
                _entry(r)
                for r in _recent(
                    db, "merger_entries", "pr_number", project, FINAL_ENTRY_STATES, since
                )
            ],
            runs=[
                _run(r) for r in _recent(db, "merger_runs", "id", project, FINAL_RUN_STATES, since)
            ],
            causes=[
                _cause(r)
                for r in _recent(db, "merger_causes", "id", project, FINAL_CAUSE_STATES, since)
            ],
        )


# ------------------------------------------------------------------------------------ writes


def _used(db: sqlite3.Connection, key: str) -> bool:
    """Whether the change with this dedup key was made before."""
    return db.execute("SELECT 1 FROM events WHERE dedup_key = ?", (key,)).fetchone() is not None


def _event(
    store: Store,
    db: sqlite3.Connection,
    key: str,
    event: MergerEvent,
    ticket_id: int | None,
    facts: Mapping[str, EventValue],
) -> int:
    event_id = store.insert_event(
        db,
        event.what.type,
        dedup_key=key,
        ticket_id=event.ticket_id if event.ticket_id is not None else ticket_id,
        data={**event.data, **facts},
    )
    if event_id is None:
        raise MergerStoreError(f"{key}: the event was written meanwhile")
    return event_id


def _upsert(db: sqlite3.Connection, table: str, key: str, columns: Mapping[str, object]) -> int:
    """Insert or replace the row of ``table`` by ``key``; returns the rowid."""
    names = [name for name in columns if not (name == "id" and columns[name] is None)]
    marks = ", ".join("?" for _ in names)
    updates = ", ".join(f"{name} = excluded.{name}" for name in names if name != key)
    cursor = db.execute(
        f"INSERT INTO {table} ({', '.join(names)}) VALUES ({marks})"  # noqa: S608 - names are ours
        f" ON CONFLICT ({key}) DO UPDATE SET {updates}",
        [columns[name] for name in names],
    )
    return cursor.lastrowid or 0


def _now(store: Store) -> datetime:
    return store.clock()


def write_lane(store: Store, db: sqlite3.Connection, lane: Lane, event: MergerEvent) -> Saved[Lane]:
    """:func:`save_lane` inside an open transaction."""
    lane = replace(lane, pause_reason=_cut_or_none(lane.pause_reason))
    if lane.paused != (lane.paused_at is not None):
        raise MergerStoreError("a paused lane needs paused_at, and only a paused lane has one")
    old = find_lane(db, lane.project)
    key = dedup_key(lane.project, event.subject or "lane", event.what, event.discriminator)
    if _used(db, key):
        stored_now = old
        if stored_now is None:
            raise MergerStoreError(f"{key}: the event exists but the row does not")
        return Saved(stored_now, written=False)
    if old is None:
        check_start("merger lane", lane.state, LANE_STARTS)
    elif old.state != lane.state:
        check_lane_transition(old.state, lane.state)
    _check_fresh(f"lane {lane.project}", None if old is None else old.event_id, lane.event_id)
    facts: dict[str, EventValue] = {
        "project": lane.project,
        "from": None if old is None else old.state.value,
        "state": lane.state.value,
        "paused": lane.paused,
        "head_sha": lane.head_sha,
    }
    event_id = _event(store, db, key, event, None, facts)
    stored = replace(lane, updated_at=_now(store), event_id=event_id)
    _upsert(db, "merger_lanes", "project", _columns(stored))
    return Saved(stored, written=True)


def _check_merged_by_hand(entry: Entry, event: MergerEvent, never: Sequence[str]) -> None:
    """Refuse ``merged`` without ``merging`` before it, unless it records a person's merge on the
    forge: the merger's own merge must not skip its intent row and the check of the base."""
    if event.data.get("by") != BY_PERSON or not entry.merge_sha:
        raise MergerStoreError(
            f"pull request {entry.pr_number}: merged without merging before it needs an event"
            f" with by = {BY_PERSON!r} and the merge commit"
        )
    if pattern := protected_branch(entry.base, never):
        raise MergerStoreError(
            f"pull request {entry.pr_number}: a person merged it into {entry.base!r} (matches"
            f" {pattern!r}), which the merger does not follow: record it as closed"
        )


def write_entry(
    store: Store,
    db: sqlite3.Connection,
    entry: Entry,
    event: MergerEvent,
    never: Sequence[str] = (),
) -> Saved[Entry]:
    """:func:`save_entry` inside an open transaction."""
    if entry.pr_number < 1:
        raise MergerStoreError(f"pull request number {entry.pr_number} is not a number")
    entry = replace(
        entry,
        title=_cut(entry.title, MAX_TITLE),
        author=_cut(entry.author),
        head_branch=_cut(entry.head_branch),
        base=_cut(entry.base),
        reason=_cut(entry.reason),
        held_by=_cut_or_none(entry.held_by),
        detail=_cut(entry.detail),
        paths_released_by=_cut_or_none(entry.paths_released_by),
    )
    if entry.state is EntryState.MERGING and (pattern := protected_branch(entry.base, never)):
        raise MergerStoreError(
            f"pull request {entry.pr_number}: the merger never merges into {entry.base!r}"
            f" (matches {pattern!r})"
        )
    old = None if entry.id is None else find_entry(db, entry.id)
    if entry.id is not None and old is None:
        raise MergerStoreError(f"there is no merger entry {entry.id}")
    subject = f"pr:{entry.pr_number}"
    key = dedup_key(entry.project, event.subject or subject, event.what, event.discriminator)
    if _used(db, key):
        stored_now = old or _entry_by_pr(db, entry.project, entry.pr_number)
        if stored_now is None:
            raise MergerStoreError(f"{key}: the event exists but the row does not")
        return Saved(stored_now, written=False)
    if old is None:
        check_start("merger entry", entry.state, ENTRY_STARTS)
    else:
        if (old.project, old.pr_number) != (entry.project, entry.pr_number):
            raise MergerStoreError(f"merger entry {old.id} belongs to another pull request")
        if old.state != entry.state:
            check_entry_transition(old.state, entry.state)
            if entry.state is EntryState.MERGED and old.state is not EntryState.MERGING:
                _check_merged_by_hand(entry, event, never)
    _check_fresh(subject, None if old is None else old.event_id, entry.event_id)
    facts: dict[str, EventValue] = {
        "project": entry.project,
        "entry_id": entry.id,
        "pr_number": entry.pr_number,
        "pr_url": entry.pr_url,
        "kind": entry.kind.value,
        "from": None if old is None else old.state.value,
        "state": entry.state.value,
        "head_sha": entry.head_sha,
        "reason": entry.reason,
    }
    event_id = _event(store, db, key, event, entry.ticket_id, facts)
    stored = replace(entry, updated_at=_now(store), event_id=event_id)
    row_id = _upsert(db, "merger_entries", "id", _columns(stored))
    return Saved(replace(stored, id=entry.id or row_id), written=True)


def write_run(store: Store, db: sqlite3.Connection, run: Run, event: MergerEvent) -> Saved[Run]:
    """:func:`save_run` inside an open transaction."""
    if run.tries < 1:
        raise MergerStoreError("a run's tries start at 1")
    failing = None if run.failing is None else tuple(_cut(n) for n in run.failing[:MAX_FAILING])
    run = replace(
        run,
        failing=failing,
        output_tail=None if run.output_tail is None else _tail(run.output_tail),
        signature=_cut_or_none(run.signature),
        host=_cut_or_none(run.host),
    )
    old = None if run.id is None else find_run(db, run.id)
    if run.id is not None and old is None:
        raise MergerStoreError(f"there is no merger run {run.id}")
    subject = f"run:{run.kind.value}:{run.sha[:12]}:{run.tries}"
    key = dedup_key(run.project, event.subject or subject, event.what, event.discriminator)
    if _used(db, key):
        stored_now = old or _run_by_key(db, run)
        if stored_now is None:
            raise MergerStoreError(f"{key}: the event exists but the row does not")
        return Saved(stored_now, written=False)
    if old is None:
        check_start("merger run", run.state, RUN_STARTS)
    else:
        same = (old.project, old.kind, old.sha, old.tries) == (
            run.project,
            run.kind,
            run.sha,
            run.tries,
        )
        if not same:
            raise MergerStoreError(f"merger run {old.id} tests another commit")
        if old.state != run.state:
            check_run_transition(old.state, run.state)
    _check_fresh(subject, None if old is None else old.event_id, run.event_id)
    facts: dict[str, EventValue] = {
        "project": run.project,
        "run_id": run.id,
        "kind": run.kind.value,
        "sha": run.sha,
        "green_sha": run.green_sha,
        "covers": run.covers,
        "tries": run.tries,
        "from": None if old is None else old.state.value,
        "state": run.state.value,
        "job_key": run.job_key,
        "cause_id": run.cause_id,
    }
    event_id = _event(store, db, key, event, None, facts)
    stored = replace(run, updated_at=_now(store), event_id=event_id)
    row_id = _upsert(db, "merger_runs", "id", _columns(stored))
    return Saved(replace(stored, id=run.id or row_id), written=True)


def write_cause(
    store: Store, db: sqlite3.Connection, cause: Cause, event: MergerEvent
) -> Saved[Cause]:
    """:func:`save_cause` inside an open transaction."""
    cause = replace(
        cause,
        signature=_cut(cause.signature),
        needs_you_reason=_cut_or_none(cause.needs_you_reason),
    )
    closed = cause.state is CauseState.CLOSED
    if closed != (cause.closed_as is not None) or closed != (cause.closed_at is not None):
        raise MergerStoreError("a closed cause needs closed_as and closed_at; an open one has none")
    old = None if cause.id is None else find_cause(db, cause.id)
    if cause.id is not None and old is None:
        raise MergerStoreError(f"there is no merger cause {cause.id}")
    if cause.id is None and not event.discriminator:
        raise MergerStoreError("a new cause's event needs a discriminator (its first run)")
    subject = f"cause:{cause.signature}" if cause.id is None else f"cause:{cause.id}"
    key = dedup_key(cause.project, event.subject or subject, event.what, event.discriminator)
    if _used(db, key):
        stored_now = old or _last_cause(db, cause.project, cause.signature)
        if stored_now is None:
            raise MergerStoreError(f"{key}: the event exists but the row does not")
        return Saved(stored_now, written=False)
    if old is None:
        check_start("merger cause", cause.state, CAUSE_STARTS)
    else:
        if (old.project, old.signature) != (cause.project, cause.signature):
            raise MergerStoreError(f"merger cause {old.id} is another cause")
        if old.state != cause.state:
            check_cause_transition(old.state, cause.state)
    _check_fresh(subject, None if old is None else old.event_id, cause.event_id)
    facts: dict[str, EventValue] = {
        "project": cause.project,
        "cause_id": cause.id,
        "signature": cause.signature,
        "from": None if old is None else old.state.value,
        "state": cause.state.value,
        "closed_as": None if cause.closed_as is None else cause.closed_as.value,
        "red_sha": cause.red_sha,
        "green_sha": cause.green_sha,
        "culprit_entry_id": cause.culprit_entry_id,
        "culprit_sha": cause.culprit_sha,
        "fix_attempts": cause.fix_attempts,
        "fix_ticket_id": cause.fix_ticket_id,
    }
    event_id = _event(store, db, key, event, cause.fix_ticket_id, facts)
    stored = replace(cause, updated_at=_now(store), event_id=event_id)
    row_id = _upsert(db, "merger_causes", "id", _columns(stored))
    return Saved(replace(stored, id=cause.id or row_id), written=True)


def _save[R: Row](
    store: Store,
    write: Callable[[Store, sqlite3.Connection, R, MergerEvent], Saved[R]],
    row: R,
    event: MergerEvent,
) -> Saved[R]:
    with store.transaction() as db:
        return write(store, db, row, event)


def save_lane(store: Store, lane: Lane, event: MergerEvent) -> Saved[Lane]:
    """Write ``lane`` (new or changed) and ``event`` in one transaction (see the module)."""
    return _save(store, write_lane, lane, event)


def save_entry(
    store: Store, entry: Entry, event: MergerEvent, never: Sequence[str] = ()
) -> Saved[Entry]:
    """Write ``entry`` (``id`` None: new) and ``event`` in one transaction (see the module).

    An entry in ``merging`` whose base is one of the branches the merger never merges into is
    refused, whatever the config says. ``merged`` comes after ``merging``, or records a person's
    merge (``by`` = :data:`BY_PERSON` in the event's data, with ``merge_sha``). ``never`` adds
    the branches of ``never_merge_into``."""
    with store.transaction() as db:
        return write_entry(store, db, entry, event, never)


def save_run(store: Store, run: Run, event: MergerEvent) -> Saved[Run]:
    """Write ``run`` (``id`` None: new) and ``event`` in one transaction (see the module)."""
    return _save(store, write_run, run, event)


def save_cause(store: Store, cause: Cause, event: MergerEvent) -> Saved[Cause]:
    """Write ``cause`` (``id`` None: new) and ``event`` in one transaction (see the module)."""
    return _save(store, write_cause, cause, event)
