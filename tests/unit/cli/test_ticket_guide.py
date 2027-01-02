import json
import textwrap
from pathlib import Path
from typing import Any

import yaml
from typer.testing import CliRunner

from torca.cli.main import app
from torca.config.load import load_config
from torca.storyfile import load, validate

CONFIG = """
[publishers.github]
type = "github"

[tickets]
required_sections = ["Why", "What to build", "Tests"]

[projects.app]
repo = "https://example.org/example-org/app.git"
publisher = "github"
base_branch = "trunk"
"""


def guide(config_folder: Path, config: str, *arguments: str) -> str:
    (config_folder / "torca.toml").write_text(config)
    result = CliRunner().invoke(app, ["ticket", "guide", *arguments])
    assert result.exit_code == 0, result.output
    return result.stdout


def test_guide_reflects_config(config_folder: Path) -> None:
    before = guide(config_folder, CONFIG)
    for wanted in ("torca.tickets/1", "## What to build"):
        assert wanted in before
    assert "Tiers" not in before
    assert "Sizes" not in before
    assert "Kinds" not in before
    assert "(base branch trunk)" in before
    example = textwrap.dedent(before.split("\nExample:\n")[1])
    assert yaml.safe_load(example)["tickets"][1]["after"] == ["export"]
    assert "body: |" in example


def test_guide_json_shape(config_folder: Path) -> None:
    data: dict[str, Any] = json.loads(guide(config_folder, CONFIG, "--json"))
    assert data["schema_name"] == "torca.tickets/1"
    assert data["required_sections"] == ["Why", "What to build", "Tests"]
    assert data["body_template"].startswith("## Why\n")
    assert not {"tiers", "sizes", "kinds", "kind_label_prefix"} & set(data)
    assert data["projects"] == {
        "app": {
            "repo": "https://example.org/example-org/app.git",
            "base_branch": "trunk",
            "required_sections": ["Why", "What to build", "Tests"],
        }
    }
    assert data["example"]["schema"] == "torca.tickets/1"


def test_guide_example_is_valid(config_folder: Path, tmp_path: Path) -> None:
    data = json.loads(guide(config_folder, CONFIG, "--json"))
    path = tmp_path / "example.json"
    path.write_text(json.dumps(data["example"]))
    assert validate(load(path), load_config(), ()) == []


def test_guide_own_template_and_empty_config(config_folder: Path) -> None:
    text = guide(config_folder, '[tickets]\nbody_template = "## Goal"\n')
    assert "## Goal" in text
    assert "Projects: none configured" in text
