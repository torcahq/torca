"""Chaos C11 (SPEC §12.2, acceptance item 8): a secret the agent prints is stored and sent nowhere.

One ticket runs the fake runner's ``emit_secret`` script: its agent prints ``options["token"]`` to
stdout and stderr, commits a file and succeeds. The token is a fresh fixture secret with the shape
of a GitHub token; the test process does not register it with the redactor, so only what torca does
itself keeps it out. After the ticket is ``in_review``:

- ``test_c11_secret_absent_everywhere``: the token and its base64 forms are in none of the places
  torca stores or sends (:func:`_places`). Places where Release 1 is known to leak are listed in
  :data:`KNOWN_LEAKS`; they make the test xfail, strictly: any other leak fails it, and once a known
  leak is fixed the test fails until its entry is removed. Release 1 leaks in one place: the job
  run's parameters carry ``spec.runner.options.token``.
- ``test_c11_secret_present_in_raw_capture``: the agent really printed the token (the search is not
  vacuous). torca keeps no unredacted capture of the agent's output, so the proof is the agent's
  own log line with the token replaced, and the search finding the token in the configuration that
  holds it.
"""

from __future__ import annotations

import base64
import contextlib
import json
import secrets
import sqlite3
import string
import sys
import tomllib
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
import tomli_w

from tests.chaos.conftest import ChaosStack
from tests.integration.torca_e2e_stack import WORKERS
from torca import prefect_io
from torca.model import job_key
from torca.prefect_io import RunInfo, StateType
from torca.redact import REDACTED
from torca.testing.prefect_harness import PrefectServer, wait_until

pytestmark = [
    pytest.mark.chaos,
    pytest.mark.skipif(sys.platform == "win32", reason="process worker, POSIX only"),
    pytest.mark.timeout(600),
]

OPTIONS_PLACE = "job run parameter spec.runner.options.token"

KNOWN_LEAKS: dict[str, str] = {
    OPTIONS_PLACE: (
        "[runners.<r>].options are copied verbatim into the JobSpec (torca.config.resolve), so a "
        "token there is sent to Prefect as a run parameter; runner options have no secret reference"
    ),
}
"""Places where the token is known to leak, with the reason (each one is a follow-up fix)."""

_FINAL = [StateType.COMPLETED, StateType.FAILED, StateType.CANCELLED, StateType.CRASHED]
_LOG_PAGE = 200


def _fixture_secret() -> str:
    """A unique token with the shape of a classic GitHub token."""
    alphabet = string.ascii_letters + string.digits
    return "ghp_" + "".join(secrets.choice(alphabet) for _ in range(36))


def _forms(secret: str) -> list[str]:
    """The secret and its base64 encodings (standard and URL-safe, with and without padding)."""
    raw = secret.encode()
    forms = {secret}
    for enc in (base64.b64encode(raw), base64.urlsafe_b64encode(raw)):
        text = enc.decode()
        forms |= {text, text.rstrip("=")}
    return sorted(forms)


class SecretStack(ChaosStack):
    """:class:`ChaosStack` whose fake runner gets ``options["token"]`` = :attr:`secret`."""

    def __init__(self, server: PrefectServer, root: Path) -> None:
        super().__init__(server, root)
        self.secret = _fixture_secret()

    def write_config(self) -> None:
        super().write_config()
        data: dict[str, Any] = tomllib.loads(self.config.read_text(encoding="utf-8"))
        data["runners"]["fake"]["options"] = {"token": self.secret}
        self.config.write_text(tomli_w.dumps(data), encoding="utf-8")


@pytest.fixture
def secret_stack(
    prefect_server: PrefectServer, prefect_api_env: None, tmp_path: Path
) -> Iterator[SecretStack]:
    """As ``chaos_stack``, with the token in the fake runner's options."""
    stack = SecretStack(prefect_server, tmp_path)
    prefect_io.configure(
        prefect_server.api_url, tmp_path / "prefect-client", state_dir=tmp_path / "client-state"
    )
    try:
        yield stack
    finally:
        stack.stop()
        prefect_io.reset()


def _is_report(run: RunInfo) -> bool:
    return "result" in run.parameters


def _run_one_ticket(stack: SecretStack) -> int:
    """Run one ``emit_secret`` ticket to ``in_review`` and wait until every flow run has ended."""
    stack.start()
    ticket = stack.add("prints a secret", script="emit_secret")
    stack.wait_state([ticket], "in_review")

    key_tag = prefect_io.key_tag(job_key("e2e", "tickets", str(ticket), 1))

    def ended() -> bool:
        runs = [r for r in prefect_io.find_runs([]) if key_tag in r.tags or _is_report(r)]
        return any(_is_report(r) for r in runs) and all(
            r.state is not None and r.state.type in _FINAL for r in runs
        )

    wait_until(ended, 60, interval=1.0, what="the job and report runs to end")
    return ticket


# ------------------------------------------------------------------------------------ places


def _flow_logs(run_id: str) -> list[str]:
    from prefect import get_client
    from prefect.client.schemas.filters import LogFilter, LogFilterFlowRunId

    flt = LogFilter(flow_run_id=LogFilterFlowRunId(any_=[run_id]))
    messages: list[str] = []
    with get_client(sync_client=True) as client:
        while True:
            page = client.read_logs(log_filter=flt, limit=_LOG_PAGE, offset=len(messages))
            messages += [log.message for log in page]
            if len(page) < _LOG_PAGE:
                return messages


def _db_texts(db: Path) -> list[str]:
    """Every text (or blob) value of every row of every table of ``db``."""
    texts: list[str] = []
    with contextlib.closing(sqlite3.connect(f"file:{db}?mode=ro", uri=True)) as conn:
        tables = [
            str(r[0]) for r in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")
        ]
        for table in tables:
            for row in conn.execute(f'SELECT * FROM "{table}"'):  # noqa: S608 - names from the db
                for value in row:
                    if isinstance(value, bytes):
                        texts.append(value.decode("utf-8", "replace"))
                    elif isinstance(value, str):
                        texts.append(value)
    return texts


def _comments(db: Path, ticket: int) -> list[str]:
    with contextlib.closing(sqlite3.connect(f"file:{db}?mode=ro", uri=True)) as conn:
        rows = conn.execute(
            "SELECT data_json FROM ticket_events WHERE ticket_id = ? AND kind = 'comment'",
            (ticket,),
        ).fetchall()
    return [str(r[0]) for r in rows]


def _job_files(stack: SecretStack, sub: str) -> list[str]:
    """The text of every file under ``<scratch>/jobs/*/<sub>/`` of every worker."""
    texts: list[str] = []
    for name in WORKERS:
        for path in sorted((stack.root / name / "scratch").glob(f"jobs/*/{sub}/**/*")):
            if path.is_file():
                texts.append(path.read_bytes().decode("utf-8", "replace"))
    return texts


def _split_options_token(parameters: dict[str, Any]) -> tuple[dict[str, Any], list[str]]:
    """``parameters`` without ``spec.runner.options.token``, and that value (if any)."""
    params = json.loads(json.dumps(parameters, default=str))
    options = (params.get("spec") or {}).get("runner", {}).get("options", {})
    token = options.pop("token", None) if isinstance(options, dict) else None
    return params, [] if token is None else [str(token)]


def _places(stack: SecretStack, ticket: int) -> dict[str, list[str]]:
    """What torca stored or sent, by place: the texts to search."""
    runs = prefect_io.find_runs([])
    reports = [r for r in runs if _is_report(r)]
    db = stack.root / "bridge" / "data" / "torca.db"
    split = [_split_options_token(dict(r.parameters)) for r in runs]
    return {
        OPTIONS_PLACE: [token for _, tokens in split for token in tokens],
        "prefect run parameters": [json.dumps(params) for params, _ in split],
        "prefect logs": [m for r in runs for m in _flow_logs(r.id)],
        "report JobResult": [json.dumps(r.parameters["result"], default=str) for r in reports],
        "torca.db": _db_texts(db),
        "ticket comments": _comments(db, ticket),
        "pull request": [
            f"{pr.get('title', '')}\n{pr.get('body', '')}" for pr in stack.forge.pull_requests()
        ],
        "job logs/": _job_files(stack, "logs"),
        "job out/": _job_files(stack, "out"),
        "process logs": [proc.log() for proc in stack.processes.values()],
    }


def _found(texts: list[str], secret: str) -> list[str]:
    """The forms of ``secret`` that occur in ``texts``."""
    return [form for form in _forms(secret) if any(form in t for t in texts)]


# ------------------------------------------------------------------------------------- tests


def test_c11_secret_absent_everywhere(secret_stack: SecretStack) -> None:
    stack = secret_stack
    ticket = _run_one_ticket(stack)
    places = _places(stack, ticket)
    assert places["report JobResult"], "no report flow run found"
    assert places["pull request"], "no pull request found"
    assert places["job logs/"], "no job log kept by a worker"

    leaks = {
        name: found for name, texts in places.items() if (found := _found(texts, stack.secret))
    }
    unexpected = {name: found for name, found in leaks.items() if name not in KNOWN_LEAKS}
    assert not unexpected, f"secret found in {sorted(unexpected)}"
    fixed = sorted(set(KNOWN_LEAKS) - set(leaks))
    assert not fixed, f"no leak any more in {fixed}: remove them from KNOWN_LEAKS"
    if leaks:
        # Strict: reached only while every known leak still leaks.
        pytest.xfail("; ".join(f"{name}: {KNOWN_LEAKS[name]}" for name in sorted(leaks)))


def test_c11_secret_present_in_raw_capture(secret_stack: SecretStack) -> None:
    stack = secret_stack
    _run_one_ticket(stack)
    logs = [
        path
        for name in WORKERS
        for path in (stack.root / name / "scratch").glob("jobs/*/logs/agent.log")
    ]
    assert len(logs) == 1, logs
    text = logs[0].read_text(encoding="utf-8")
    # The agent printed the token on both streams; torca replaced it before writing.
    assert f"fake agent: token is {REDACTED}" in text, text
    assert f"fake agent: and on stderr {REDACTED}" in text, text
    # The search finds the token where it is meant to be: the configuration that holds it.
    assert _found([stack.config.read_text(encoding="utf-8")], stack.secret) == [stack.secret]
