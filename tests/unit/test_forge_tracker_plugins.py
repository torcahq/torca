"""Forges and trackers that come from an installed package (``torca.publishers``, ``torca.trackers``
and ``torca.tracker_flows``), and the types that moved to ``plugins/`` when they are not installed.
"""

from __future__ import annotations

import sys
import textwrap
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import pytest
from prefect import flow

from torca import plugins
from torca.bridge import CONTROL_FLOWS, control_deployments
from torca.config.load import ConfigError, load_config
from torca.config.schema import TorcaConfig

PACKAGE_SOURCE = """
from pydantic import BaseModel, ConfigDict
from prefect import flow


class TinyTracker:
    class Config(BaseModel):
        model_config = ConfigDict(extra="forbid")
        board: str


@flow(name="tiny_feeder")
def tiny_feeder() -> None:
    return None
"""
CONFIG = """
[projects.api]
repo = "https://example.com/example-org/api.git"
publisher = "github"

[publishers.github]
type = "github"

{extra}
"""


@pytest.fixture
def tiny_package(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Install ``torca-tracker-tiny``: a tracker with a flow."""
    site = tmp_path / "site"
    (site / "tiny_tracker_pkg").mkdir(parents=True)
    (site / "tiny_tracker_pkg" / "__init__.py").write_text(PACKAGE_SOURCE, encoding="utf-8")
    info = site / "torca_tracker_tiny-1.0.dist-info"
    info.mkdir()
    (info / "METADATA").write_text(
        "Metadata-Version: 2.1\nName: torca-tracker-tiny\nVersion: 1.0\n", encoding="utf-8"
    )
    (info / "entry_points.txt").write_text(
        textwrap.dedent("""\
            [torca.trackers]
            tiny = tiny_tracker_pkg:TinyTracker

            [torca.tracker_flows]
            tiny = tiny_tracker_pkg:tiny_feeder
            """),
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(site))
    for name in [m for m in sys.modules if m.startswith("tiny_tracker_pkg")]:
        monkeypatch.delitem(sys.modules, name)
    for name, path in plugins._entry_points("torca.trackers", "tracker").items():
        monkeypatch.setitem(plugins.TRACKERS, name, path)


def test_an_installed_tracker_is_listed_without_being_imported(tiny_package: None) -> None:
    assert "tiny" in plugins.available("tracker")
    assert "tiny_tracker_pkg" not in sys.modules
    assert plugins.tracker_flows()["tiny"] == "tiny_tracker_pkg.tiny_feeder"
    assert "tiny_tracker_pkg" not in sys.modules


def test_a_config_may_use_an_installed_tracker_and_its_keys_are_checked(
    tiny_package: None, tmp_path: Path
) -> None:
    path = tmp_path / "torca.toml"
    path.write_text(
        CONFIG.format(extra='[trackers.board]\ntype = "tiny"\nboard = "b1"\n'), encoding="utf-8"
    )
    assert load_config(path).trackers["board"].type == "tiny"

    path.write_text(
        CONFIG.format(extra='[trackers.board]\ntype = "tiny"\nbaord = "b1"\n'), encoding="utf-8"
    )
    with pytest.raises(ConfigError):
        load_config(path)


def test_the_bridge_serves_the_flow_of_a_configured_tracker_plugin(tiny_package: None) -> None:
    def served(config: Mapping[str, Any]) -> set[str]:
        return {str(d.flow_name) for d in control_deployments(TorcaConfig.model_validate(config))}

    assert served({}) == set(CONTROL_FLOWS)
    both = {"trackers": {"board": {"type": "tiny", "board": "b1"}}}
    assert served(both) == {*CONTROL_FLOWS, "tiny_feeder"}


def test_a_tracker_flow_of_the_core_name_is_not_a_second_deployment() -> None:
    @flow(name="intake")
    def other() -> None:
        return None

    cfg = TorcaConfig.model_validate({})
    names = [str(d.flow_name) for d in control_deployments(cfg, {"intake": other})]
    assert names.count("intake") == 1


@pytest.mark.parametrize(
    ("kind", "type_", "package", "table"),
    [
        ("publisher", "gitea", "torca-forge-gitea", 'publishers.x]\ntype = "gitea"\n'),
        ("publisher", "gitlab", "torca-forge-gitlab", 'publishers.x]\ntype = "gitlab"\n'),
        (
            "tracker",
            "github_issues",
            "torca-tracker-github-issues",
            'trackers.x]\ntype = "github_issues"\nrepos = ["example-org/api"]\ntoken = "env:T"\n',
        ),
    ],
)
def test_a_moved_type_that_is_not_installed_names_the_package(
    kind: plugins.PluginKind,
    type_: str,
    package: str,
    table: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delitem(plugins._table(kind), type_, raising=False)
    path = tmp_path / "torca.toml"
    path.write_text(CONFIG.format(extra=f"[{table}"), encoding="utf-8")

    with pytest.raises(ConfigError) as caught:
        load_config(path)

    assert any(
        f'{kind} type "{type_}" is not installed' in text
        and f"#subdirectory=plugins/{package}" in text
        for _, text in caught.value.problems
    ), caught.value.problems
    with pytest.raises(plugins.UnknownPluginError, match=f"#subdirectory=plugins/{package}"):
        plugins.load(kind, type_)


def test_the_moved_modules_are_not_in_the_core() -> None:
    import importlib.util

    for module in (
        "torca.publishers.gitea",
        "torca.publishers.gitlab",
        "torca.trackers.github_api",
        "torca.trackers.github_trusted",
        "torca.core.github_feeder",
        "torca.flows.github_issues",
    ):
        assert importlib.util.find_spec(module) is None
