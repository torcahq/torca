"""REPO-SECTIONS: a repository profile can set the headings its tickets need."""

import json
from pathlib import Path
from typing import Any

import pytest
from typer.testing import CliRunner, Result

from torca.cli.main import app
from torca.control import repos
from torca.mcp.tools import tickets as mcp_tickets
from torca.store import Store

CONFIG = """
[publishers.github]
type = "github"

[tickets]
required_sections = ["Why"]

[repos.strict]
repo = "https://example.org/example-org/strict.git"
publisher = "github"
required_sections = ["Why", "Tests"]

[repos.free]
repo = "https://example.org/example-org/free.git"
publisher = "github"
required_sections = []

[repos.plain]
repo = "https://example.org/example-org/plain.git"
publisher = "github"
"""

WHY = "## Why\n\nx\n"
BOTH = "## Why\n\nx\n\n## Tests\n\ny\n"


@pytest.fixture(autouse=True)
def bridge(config_folder: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    (config_folder / "torca.toml").write_text(CONFIG)
    monkeypatch.setenv("TORCA_DATA_DIR", str(tmp_path / "data"))


def run(*arguments: str) -> Result:
    return CliRunner().invoke(app, list(arguments))


def story(*tickets: tuple[str, str, str]) -> str:
    return json.dumps(
        {
            "schema": "torca.tickets/1",
            "tickets": [
                {"ref": ref, "title": f"Do {ref}", "project": project, "body": body}
                for ref, project, body in tickets
            ],
        }
    )


def errors(text: str, tmp_path: Path) -> set[tuple[str, str]]:
    path = tmp_path / "s.json"
    path.write_text(text)
    result = run("--json", "ticket", "add", "--from", str(path), "--dry-run")
    found: set[tuple[str, str]] = set()
    for line in (result.output + (result.stderr if result.stderr_bytes else "")).splitlines():
        for ref in ("strict", "free", "plain", "new"):
            if 'missing section "## Tests"' in line and f"ticket {ref}" in line:
                found.add((ref, "Tests"))
            if 'missing section "## Why"' in line and f"ticket {ref}" in line:
                found.add((ref, "Why"))
    return found


def test_each_ticket_of_one_file_is_checked_against_its_own_list(tmp_path: Path) -> None:
    text = story(
        ("strict", "strict", WHY),
        ("free", "free", ""),
        ("plain", "plain", ""),
        ("new", "new-repo", ""),
    )
    assert errors(text, tmp_path) == {("strict", "Tests"), ("plain", "Why"), ("new", "Why")}


def test_dry_run_and_mcp_agree(tmp_path: Path) -> None:
    text = story(("strict", "strict", WHY), ("free", "free", ""), ("plain", "plain", ""))
    path = tmp_path / "s.json"
    path.write_text(text)
    dry = run("ticket", "add", "--from", str(path), "--dry-run")
    assert dry.exit_code != 0
    checked = mcp_tickets.validate(None, text)
    assert checked["valid"] is False
    assert sorted((e["ref"], e["message"]) for e in checked["errors"]) == [
        ("plain", 'missing section "## Why"'),
        ("strict", 'missing section "## Tests"'),
    ]
    for message in ("ticket strict", 'missing section "## Tests"', "ticket plain"):
        assert message in dry.output + dry.stderr
    assert mcp_tickets.add(None, text)["added"] is False
    assert mcp_tickets.validate(None, story(("strict", "strict", BOTH)))["valid"] is True


def test_a_repository_named_by_address_and_new_uses_the_bridges_list(tmp_path: Path) -> None:
    ticket = {
        "ref": "a",
        "title": "t",
        "repo": "https://example.org/other/brand-new.git",
        "body": "no headings",
    }
    text = json.dumps({"schema": "torca.tickets/1", "tickets": [ticket]})
    checked = mcp_tickets.validate(None, text)
    assert 'missing section "## Why"' in [e["message"] for e in checked["errors"]]
    ticket["repo"] = "https://example.org/example-org/free.git"  # a known profile, by address
    text = json.dumps({"schema": "torca.tickets/1", "tickets": [ticket]})
    assert mcp_tickets.validate(None, text)["valid"] is True


def test_edit_uses_the_tickets_repository(tmp_path: Path) -> None:
    store = Store.in_data_dir()
    ids = {
        name: store.add_ticket(project=name, title=name, created_by="t", body=BOTH)[0].id
        for name in ("strict", "free", "plain")
    }

    def edit(name: str, body: str) -> Result:
        return run("ticket", "edit", str(ids[name]), "--body", body)

    assert edit("strict", WHY).exit_code != 0
    assert edit("free", "anything").exit_code == 0
    assert edit("plain", WHY).exit_code == 0
    refused = edit("plain", "nothing")
    assert refused.exit_code != 0
    assert 'missing section "## Why"' in refused.output + refused.stderr
    assert edit("strict", BOTH + "more").exit_code == 0


def guide(*arguments: str) -> str:
    result = run("ticket", "guide", *arguments)
    assert result.exit_code == 0, result.output
    return result.stdout


def test_guide_lists_the_repositories_that_differ(
    config_folder: Path,
) -> None:
    text = guide()
    assert "Required sections: ## Why\n  free: none\n  strict: ## Why, ## Tests\n" in text
    data: dict[str, Any] = json.loads(guide("--json"))
    assert data["required_sections"] == ["Why"]
    assert {n: p["required_sections"] for n, p in data["projects"].items()} == {
        "free": [],
        "plain": ["Why"],
        "strict": ["Why", "Tests"],
    }


def test_guide_with_no_and_one_differing_repository(config_folder: Path) -> None:
    base = '[publishers.github]\ntype = "github"\n\n[tickets]\nrequired_sections = ["Why"]\n'
    repo = '\n[repos.{}]\nrepo = "https://example.org/o/{}.git"\npublisher = "github"\n{}\n'
    (config_folder / "torca.toml").write_text(base + repo.format("a", "a", ""))
    assert "Required sections: ## Why\n\n" in guide()
    (config_folder / "torca.toml").write_text(
        base + repo.format("a", "a", "") + repo.format("b", "b", 'required_sections = ["Tests"]')
    )
    assert "Required sections: ## Why\n  b: ## Tests\n\n" in guide()


def test_repos_list_carries_each_list() -> None:
    found = {r.name: r.required_sections for r in repos.summarize_repos(None).repos}
    assert found == {"free": [], "plain": ["Why"], "strict": ["Why", "Tests"]}


def test_repo_set_takes_a_list(tmp_path: Path) -> None:
    done = run("repo", "add", "https://example.org/o/stored.git", "--name", "stored")
    assert done.exit_code == 0, done.output + done.stderr
    done = run("repo", "set", "stored", "--set", 'required_sections=["Why", "Tests"]')
    assert done.exit_code == 0, done.output + done.stderr
    found = {
        r.name: r.required_sections
        for r in __import__("torca.control.repos", fromlist=["x"]).summarize_repos(None).repos
    }
    assert found["stored"] == ["Why", "Tests"]
