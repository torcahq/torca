"""The page ``docs/feature-queues.md``: its story file parses, and its links resolve."""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from torca.config.schema import TorcaConfig
from torca.storyfile import loads, validate

ROOT = Path(__file__).resolve().parents[2]
PAGE = ROOT / "docs" / "feature-queues.md"
LINKED_FROM = [
    ROOT / "README.md",
    ROOT / "docs" / "ticket-queues.md",
    ROOT / "docs" / "writing-tickets.md",
]
CONFIG = TorcaConfig.model_validate(
    {
        "projects": {
            "api": {"repo": "https://example.org/example-org/api.git", "publisher": "fake"},
            "web": {"repo": "https://example.org/example-org/web.git", "publisher": "fake"},
        },
    }
)
_YAML_BLOCK = re.compile(r"^```yaml\n(.*?)^```", re.S | re.M)
_LINK = re.compile(r"\]\(([^)\s]+)\)")


def story_text() -> str:
    blocks = _YAML_BLOCK.findall(PAGE.read_text(encoding="utf-8"))
    assert len(blocks) == 1, "the page holds exactly one story file"
    return blocks[0]


def test_story_file_of_the_page_is_valid() -> None:
    story = loads(story_text())
    assert validate(story, CONFIG, ()) == []
    assert [t.ref for t in story.tickets] == ["api-export", "web-export"]
    assert {t.project for t in story.tickets} == {"api", "web"}
    assert {t.group for t in story.tickets} == {"CHK-1", "CHK-2"}
    assert story.tickets[1].after == ["api-export"]


def _anchors(text: str) -> set[str]:
    slugs = set()
    for title in re.findall(r"^#+\s+(.*?)\s*$", text, re.M):
        slug = re.sub(r"[^\w\- ]", "", title.lower()).replace(" ", "-")
        slugs.add(slug)
    return slugs


@pytest.mark.parametrize("path", [PAGE, *LINKED_FROM], ids=lambda p: str(p.relative_to(ROOT)))
def test_links_resolve(path: Path) -> None:
    text = re.sub(r"^```.*?^```", "", path.read_text(encoding="utf-8"), flags=re.S | re.M)
    for target in _LINK.findall(text):
        if re.match(r"[a-z]+:", target):
            continue
        name, _, anchor = target.partition("#")
        found = (path.parent / name).resolve() if name else path
        assert found.exists(), f"{path.name}: {target} does not exist"
        if anchor and found.suffix == ".md":
            assert anchor in _anchors(found.read_text(encoding="utf-8")), f"{path.name}: {target}"


@pytest.mark.parametrize("path", LINKED_FROM, ids=lambda p: str(p.relative_to(ROOT)))
def test_page_is_linked(path: Path) -> None:
    assert "feature-queues.md" in path.read_text(encoding="utf-8")
