"""``paths_overlap``: files, folders, globs and shared entries (docs/landing.md)."""

from __future__ import annotations

import pytest

from torca.landing import paths_overlap


def test_file_vs_folder_overlap() -> None:
    assert paths_overlap(["src/app/x.py"], ["src/app/"], []) == ["src/app/x.py"]
    assert paths_overlap(["src/app/"], ["src/app/x.py"], []) == ["src/app/"]
    assert paths_overlap(["src/app/x.py", "README.md"], ["./src/app/x.py"], []) == ["src/app/x.py"]
    assert paths_overlap(["src/app/x.py"], ["src/application/"], []) == []
    assert paths_overlap(["src/app/x.py"], ["src/app/y.py"], []) == []


@pytest.mark.parametrize(
    ("a", "b", "overlap"),
    [
        ("docs/*.md", "docs/landing.md", True),
        ("docs/*.md", "docs/api/x.md", False),
        ("docs/**", "docs/api/x.md", True),
        ("**/*.py", "src/app/x.py", True),
        ("**/*.py", "x.py", True),
        ("src/*", "src/app/", True),
        ("src/*.py", "src/*.md", False),
        ("src/**", "src/app/*.py", True),
        ("src/app/*.py", "src/**", True),
        ("docs/", "docs/*.md", True),
        ("src/x.p?", "src/x.py", True),
    ],
)
def test_glob_overlap(a: str, b: str, overlap: bool) -> None:
    assert bool(paths_overlap([a], [b], [])) is overlap
    assert bool(paths_overlap([b], [a], [])) is overlap


def test_shared_never_overlaps() -> None:
    shared = ["CHANGELOG.md", "changes/*.md", "registry/"]
    a = ["CHANGELOG.md", "changes/60.added.md", "registry/items.toml", "src/x.py"]
    b = ["CHANGELOG.md", "changes/*.md", "registry/", "src/"]
    assert paths_overlap(a, b, shared) == ["src/x.py"]
    assert paths_overlap(["changes/60.added.md"], ["changes/"], shared) == []
