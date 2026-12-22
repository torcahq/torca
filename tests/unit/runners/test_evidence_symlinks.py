"""A symlink the child plants in the job folder must not steer worker reads or writes."""

from __future__ import annotations

import json
from pathlib import Path

from torca.runners.stream import StreamEvidence, _write_evidence, read_evidence


class Evidence(StreamEvidence):
    status: str | None = None
    ok: bool = False


def test_write_does_not_follow_a_planted_tmp_symlink(tmp_path: Path) -> None:
    victim = tmp_path / "victim.txt"
    victim.write_text("keep me", encoding="utf-8")
    result = tmp_path / "result.json"
    result.write_text("{}", encoding="utf-8")
    (tmp_path / "result.json.tmp").symlink_to(victim)  # the planted name used before

    _write_evidence(result, Evidence.model_validate({"ok": True}))

    assert victim.read_text(encoding="utf-8") == "keep me"
    assert json.loads(result.read_text(encoding="utf-8")) == {"ok": True}


def test_read_refuses_a_symlinked_result(tmp_path: Path) -> None:
    secret = tmp_path / "other.json"
    secret.write_text(json.dumps({"token": "FAKE-value"}), encoding="utf-8")
    result = tmp_path / "result.json"
    result.symlink_to(secret)

    assert read_evidence(result, Evidence) is None


def test_read_still_reads_a_regular_file(tmp_path: Path) -> None:
    result = tmp_path / "result.json"
    result.write_text(json.dumps({"status": "ok"}), encoding="utf-8")
    assert read_evidence(result, Evidence) == Evidence(status="ok")


def test_read_refuses_a_fifo_and_a_hard_link(tmp_path: Path) -> None:
    import os

    fifo = tmp_path / "result.json"
    os.mkfifo(fifo)
    assert read_evidence(fifo, Evidence) is None  # returns at once: the open does not block

    other = tmp_path / "other.json"
    other.write_text(json.dumps({"x": 1}), encoding="utf-8")
    linked = tmp_path / "linked.json"
    os.link(other, linked)
    assert read_evidence(linked, Evidence) is None  # a second link to a file outside the folder
