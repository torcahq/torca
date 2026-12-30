import io
import json
from pathlib import Path
from typing import Any

import pytest
import yaml

from torca.config.schema import TorcaConfig
from torca.storyfile import Problem, StoryFileError, json_schema, load, validate

SCHEMA_FILE = Path(__file__).resolve().parents[2] / "docs" / "schemas" / "tickets-1.json"
BODY = "## Why\n\nx\n\n## What to build\n\ny\n\n## Tests\n\nz\n"
CONFIG = TorcaConfig.model_validate(
    {
        "projects": {
            "app": {"repo": "https://example.org/example-org/app.git", "publisher": "fake"}
        },
    }
)


def ticket(ref: str = "a", **keys: Any) -> dict[str, Any]:
    return {"ref": ref, "title": "Add export", "body": BODY, "project": "app", **keys}


def document(*tickets: dict[str, Any]) -> dict[str, Any]:
    return {"schema": "torca.tickets/1", "tickets": list(tickets)}


def write(folder: Path, data: object, name: str = "stories.json") -> Path:
    path = folder / name
    path.write_text(data if isinstance(data, str) else json.dumps(data), encoding="utf-8")
    return path


def check(
    folder: Path, *tickets: dict[str, Any], ids: tuple[int, ...] = (), config: TorcaConfig = CONFIG
) -> list[tuple[str, str, str]]:
    problems = validate(load(write(folder, document(*tickets))), config, ids)
    return [(p.ref, p.field, p.message) for p in problems]


def test_valid_file_no_problems(tmp_path: Path) -> None:
    by_repo = ticket("b", project=None, repo="Example-Org/app", after=["a"], priority=90)
    assert check(tmp_path, ticket(labels=["x"]), by_repo) == []


def test_all_problems_listed(tmp_path: Path) -> None:
    found = check(
        tmp_path,
        ticket("a", project="nope", title=" "),
        ticket("a", title="two\nlines"),
        ticket("b", repo="example-org/app"),
        ticket("c", project=None),
        ticket("d", project=None, repo="example-org/other"),
        ticket("e", body=BODY + "é" * CONFIG.intake.max_body_bytes),
    )
    assert [(ref, field) for ref, field, _ in found] == [
        ("a", "title"),
        ("a", "project"),
        ("a", "ref"),
        ("a", "title"),
        ("b", "project"),
        ("c", "project"),
        ("d", "repo"),
        ("e", "body"),
    ]


def test_shape_problems_all_listed(tmp_path: Path) -> None:
    bad = document(
        ticket("a", priority=101, colour="red", title="t" * 257),
        {"title": "no ref", "body": BODY, "after": [1.5]},
    )
    with pytest.raises(StoryFileError) as error:
        load(write(tmp_path, bad))
    assert {(p.ref, p.field) for p in error.value.problems} == {
        ("a", "priority"),
        ("a", "colour"),
        ("a", "title"),
        ("#2", "ref"),
        ("#2", "after.0"),
    }
    assert len(error.value.problems) == 5


@pytest.mark.parametrize(
    ("name", "text"),
    [
        ("s.yaml", "a: [unclosed"),
        ("s.yaml", "when: 2026-02-30"),
        ("s.json", "schema: torca.tickets/1"),
        ("s.yaml", "- just a list"),
        ("s.yaml", ""),
    ],
)
def test_unreadable_files(tmp_path: Path, name: str, text: str) -> None:
    with pytest.raises(StoryFileError):
        load(write(tmp_path, text, name))


def test_missing_file(tmp_path: Path) -> None:
    with pytest.raises(StoryFileError, match="cannot read"):
        load(tmp_path / "none.yaml")


def test_after_refs_and_ids(tmp_path: Path) -> None:
    assert check(tmp_path, ticket("a", after=[7, "b"]), ticket("b"), ids=(7,)) == []
    found = check(tmp_path, ticket("a", after=[8, "zz", "7"]), ids=(7,))
    assert found == [
        ("a", "after", "no ticket 8"),
        ("a", "after", 'no ticket in this file has the ref "zz"'),
        ("a", "after", 'no ticket in this file has the ref "7"'),
    ]


def test_cycle_refused(tmp_path: Path) -> None:
    found = check(
        tmp_path,
        ticket("a", after=["b"]),
        ticket("b", after=["c"]),
        ticket("c", after=["a"]),
        ticket("d", after=["d", "a"]),
    )
    assert found == [
        ("a", "after", "dependency cycle: a after b after c after a"),
        ("d", "after", "dependency cycle: d after d"),
    ]


def test_tier_and_size_are_problems(tmp_path: Path) -> None:
    gone = "is no longer part of torca: name a `model` of the ticket or its project"
    assert check(tmp_path, ticket(tier="high", size="M")) == [
        ("a", "tier", gone),
        ("a", "size", gone),
    ]


def test_free_text_without_headings_is_accepted(tmp_path: Path) -> None:
    assert CONFIG.tickets.required_sections == []
    assert check(tmp_path, ticket(body="Make the export faster; see the report page.")) == []


def test_missing_section(tmp_path: Path) -> None:
    body = "## Why\n\n### What to build\n\n```\n## Tests\n```\n"
    required = CONFIG.model_copy(
        update={
            "tickets": CONFIG.tickets.model_copy(
                update={"required_sections": ["Why", "What to build", "Tests"]}
            )
        }
    )
    assert check(tmp_path, ticket(body=body), config=required) == [
        ("a", "body", 'missing section "## What to build"'),
        ("a", "body", 'missing section "## Tests"'),
    ]
    own = CONFIG.model_copy(
        update={"tickets": CONFIG.tickets.model_copy(update={"required_sections": ["Risk"]})}
    )
    assert check(tmp_path, ticket(body="## Risk ##\r\n"), config=own) == []


def test_yaml_and_json_equal(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    data = document(ticket(after=[3], priority=10, labels=["x"]))
    from_json = load(write(tmp_path, data))
    text = yaml.safe_dump(data, sort_keys=False)
    assert load(write(tmp_path, text, "stories.yaml")) == from_json
    stdin = io.TextIOWrapper(io.BytesIO(text.encode()))
    monkeypatch.setattr("sys.stdin", stdin)
    assert load("-") == from_json


def test_problem_text() -> None:
    assert str(Problem("a", "tier", "bad")) == "ticket a: tier: bad"
    assert str(Problem("", "", "bad")) == "file: bad"


def test_published_schema_matches_model() -> None:
    published = json.loads(SCHEMA_FILE.read_text(encoding="utf-8"))
    assert published == json_schema(), (
        "docs/schemas/tickets-1.json is out of date; regenerate it with:\n"
        'uv run python -c "import json; from torca.storyfile import json_schema; '
        'print(json.dumps(json_schema(), indent=2))" > docs/schemas/tickets-1.json'
    )


def test_storyfile_touches_optional(tmp_path: Path) -> None:
    path = write(tmp_path, document(ticket("a", touches=["./docs/*.md"]), ticket("b")))
    assert [t.touches for t in load(path).tickets] == [["docs/*.md"], []]

    with pytest.raises(StoryFileError) as error:
        load(write(tmp_path, document(ticket("a", touches=["ok", "/abs"]))))
    (problem,) = error.value.problems
    assert (problem.ref, problem.field) == ("a", "touches.1")
    assert "touches entry '/abs'" in problem.message


def test_story_ticket_can_name_a_model(tmp_path: Path) -> None:
    assert check(tmp_path, ticket(model="opus")) == []
