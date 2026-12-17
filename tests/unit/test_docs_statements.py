"""Statements in ``docs/`` that must agree with what torca does."""

from __future__ import annotations

from pathlib import Path

DOCS = Path(__file__).resolve().parents[2] / "docs"


def _paragraphs(name: str) -> list[str]:
    """The blocks of a page between blank lines, each on one line."""
    return [" ".join(block.split()) for block in (DOCS / name).read_text("utf-8").split("\n\n")]


def test_resume_all_is_not_documented_as_lifting_every_pause() -> None:
    """``all`` is a scope of its own; only no scope or ``--all`` lifts every pause."""
    lines = (DOCS / "operations.md").read_text("utf-8").splitlines()
    (row,) = [line for line in lines if line.startswith("| `torca resume all` |")]
    assert row == "| `torca resume all` | lift the pause made by `torca pause` |"
    (text,) = [p for p in _paragraphs("operations.md") if p.startswith("`torca resume` with no")]
    assert text.startswith("`torca resume` with no scope (or `--all`) lifts every pause,")


def test_a_scraper_token_is_documented_as_a_full_host_token() -> None:
    (text,) = [p for p in _paragraphs("security.md") if "it reads `/metrics`" in p]
    assert "scraper is a full host token, which can also submit runs and push to repos" in text
