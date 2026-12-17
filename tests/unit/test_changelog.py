"""The built release notes (``CHANGELOG.md``)."""

import re
from pathlib import Path

CHANGELOG = (Path(__file__).parents[2] / "CHANGELOG.md").read_text(encoding="utf-8")


def test_no_doubled_bullets() -> None:
    # A fragment that starts with "- " renders as "- - ...": towncrier adds the bullet itself.
    assert re.findall(r"^[ \t]*[-*] [-*] .*$", CHANGELOG, flags=re.MULTILINE) == []


def test_no_development_versions() -> None:
    # Readers install releases; a ``.devN`` version is not one of them.
    assert re.findall(r"\b\d+\.\d+\.\d+\.dev\d+", CHANGELOG) == []
