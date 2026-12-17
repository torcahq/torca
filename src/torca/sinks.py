"""Event sinks: forward torca's lifecycle events to webhooks (SPEC §4.10).

The store's ``events`` table is the outbox. Each ``[[events.sinks]]`` has a cursor, the id of the
last event it is done with, in ``<data dir>/sinks/<name>.cursor``. :func:`forward` runs once per
reconcile pass and sends each sink at most one batch after its cursor. The cursor moves only when
the receiver answers 2xx, so delivery is at least once and no flow waits for a receiver.

A sink that fails is skipped for 2, 4, 8, … passes, at most :data:`MAX_BACKOFF_S`. The count is
kept in ``<name>.backoff``, not in memory: every reconcile pass runs in its own process.
"""

from __future__ import annotations

import contextlib
import logging
import os
import tempfile
from fnmatch import fnmatchcase
from pathlib import Path

import httpx

from torca import paths
from torca.config.schema import SinkConfig, TorcaConfig
from torca.config.secrets import SecretError, SecretResolver
from torca.store import Event, Store

__all__ = ["MAX_BACKOFF_S", "SCHEMA", "TIMEOUT_S", "SinkError", "forward"]

SCHEMA = "torca.events/1"
TIMEOUT_S = 10.0
MAX_BACKOFF_S = 30 * 60

_log = logging.getLogger(__name__)


class SinkError(Exception):
    """At least one sink failed in this pass."""


def forward(config: TorcaConfig, store: Store, installation: str) -> None:
    """Send every sink that is not backing off its next batch.

    A failing sink does not stop the others; :class:`SinkError` names the failures at the end.
    It never holds a URL or a token.
    """
    if not config.events.sinks:
        return
    folder = paths.data_dir(config.bridge.data_dir) / "sinks"
    folder.mkdir(parents=True, exist_ok=True)
    most_skips = max(1, MAX_BACKOFF_S // config.reconcile.interval_s)
    events: list[Event] | None = None
    failed: list[str] = []
    for sink in config.events.sinks:
        backoff = folder / f"{sink.name}.backoff"
        try:
            failures, skips = _read_backoff(backoff)
            if skips > 0:
                _write(backoff, f"{failures} {skips - 1}")
                continue
            if events is None:
                events = store.list_events()
            try:
                _send_batch(sink, folder / f"{sink.name}.cursor", events, installation)
            except Exception:
                failures += 1
                # The exponent is capped so that a long outage does not build a huge number.
                _write(backoff, f"{failures} {min(2 ** min(failures, 16), most_skips)}")
                raise
            backoff.unlink(missing_ok=True)
        except Exception as e:  # one broken sink must not stop the others
            reason = _reason(e)
            _log.warning("event sink %s: %s", sink.name, reason)
            failed.append(f"{sink.name}: {reason}")
    if failed:
        raise SinkError("; ".join(failed))


def _send_batch(
    sink: SinkConfig, cursor_file: Path, events: list[Event], installation: str
) -> None:
    end = events[-1].id if events else 0
    try:
        cursor = int(cursor_file.read_text(encoding="utf-8"))
    except FileNotFoundError:
        cursor = 0 if sink.from_start else end
        _write(cursor_file, str(cursor))
    new = [event for event in events if event.id > cursor]
    if not new:
        return
    matching = [e for e in new if any(fnmatchcase(e.type, kind) for kind in sink.kinds)]
    batch = matching[: sink.batch_max]
    if batch:
        _post(sink, batch, installation)
    # With nothing left over, the cursor also passes the events the filter left out.
    done = batch[-1].id if len(matching) > len(batch) else end
    _write(cursor_file, str(done))


def _post(sink: SinkConfig, batch: list[Event], installation: str) -> None:
    headers = {}
    if sink.token:
        token = SecretResolver().resolve(sink.token)
        headers["Authorization"] = f"Bearer {token.get_secret_value()}"
    body = {
        "schema": SCHEMA,
        "installation": installation,
        "events": [
            {
                "id": e.id,
                "ts": e.ts.isoformat(),
                "type": e.type,
                "job_key": e.job_key,
                "ticket_id": e.ticket_id,
                "dedup_key": e.dedup_key,
                "data": e.data,
            }
            for e in batch
        ],
    }
    # Streamed so that the answer's body, which is of no use here, is never read.
    with httpx.stream("POST", sink.url, json=body, headers=headers, timeout=TIMEOUT_S) as answer:
        if not answer.is_success:
            raise SinkError(f"HTTP {answer.status_code}")


def _reason(error: Exception) -> str:
    # Other messages may quote the URL or a header, so only the type is used for them.
    if isinstance(error, SinkError | SecretError):
        return str(error)
    return type(error).__name__


def _read_backoff(path: Path) -> tuple[int, int]:
    """``(failures in a row, passes still to skip)``; a missing or damaged file means none."""
    with contextlib.suppress(FileNotFoundError, ValueError):
        failures, skips = path.read_text(encoding="utf-8").split()
        return int(failures), int(skips)
    return 0, 0


def _write(path: Path, text: str) -> None:
    """Replace ``path`` atomically."""
    fd, tmp = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as file:
            file.write(text + "\n")
            file.flush()
            os.fsync(file.fileno())
        os.replace(tmp, path)
    finally:
        Path(tmp).unlink(missing_ok=True)
