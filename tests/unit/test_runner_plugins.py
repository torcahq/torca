"""Runners that come from an installed package (entry point group ``torca.runners``).

A tiny fake runner package is "installed" (its ``dist-info`` is on ``sys.path``, as an install
puts it in ``site-packages``); and the runner types that moved to ``plugins/`` give a config error
that names the package when it is not installed.
"""

from __future__ import annotations

import sys
import textwrap
from pathlib import Path

import pytest
from torca_testing.conformance import RunnerConformance

from torca import plugins
from torca.config.load import ConfigError, load_config
from torca.plugins import RUNNERS, RunnerProbe

RUNNER_SOURCE = """
from torca.plugins import CredentialPlan, RunContext, RunnerProbe, RunnerRequest, RunnerResult


class TinyRunner:
    PLUGIN_NAME = "never_read_from_here"

    def probe(self) -> RunnerProbe:
        return RunnerProbe(available=True, version="1", authenticated=True, detail="tiny")

    def credentials(self) -> CredentialPlan:
        return CredentialPlan()

    def run(self, req: RunnerRequest, ctx: RunContext) -> RunnerResult:
        raise NotImplementedError
"""
CONFIG = """
[projects.api]
repo = "https://example.com/example-org/api.git"
publisher = "github"

[publishers.github]
type = "github"

[runners.agent]
type = "{type}"
"""


@pytest.fixture
def tiny_package(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Install ``torca-runner-tiny``: module, ``dist-info`` with an entry point, and the tables."""
    site = tmp_path / "site"
    (site / "tiny_runner_pkg").mkdir(parents=True)
    (site / "tiny_runner_pkg" / "__init__.py").write_text(RUNNER_SOURCE, encoding="utf-8")
    info = site / "torca_runner_tiny-1.0.dist-info"
    info.mkdir()
    (info / "METADATA").write_text(
        "Metadata-Version: 2.1\nName: torca-runner-tiny\nVersion: 1.0\n", encoding="utf-8"
    )
    (info / "entry_points.txt").write_text(
        textwrap.dedent("""\
            [torca.runners]
            tiny = tiny_runner_pkg:TinyRunner
            """),
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(site))
    for name in [m for m in sys.modules if m.startswith("tiny_runner_pkg")]:
        monkeypatch.delitem(sys.modules, name)
    for name, path in plugins._entry_points().items():
        monkeypatch.setitem(RUNNERS, name, path)


def test_an_installed_package_adds_its_type_without_being_imported(tiny_package: None) -> None:
    assert "tiny" in plugins.available("runner")
    assert RUNNERS["tiny"] == "tiny_runner_pkg.TinyRunner"
    assert "tiny_runner_pkg" not in sys.modules  # listed, not imported
    cls = plugins.load("runner", "tiny")
    assert cls.__name__ == "TinyRunner"
    assert plugins.config_model("runner", "tiny") is None


def test_the_probe_of_an_installed_runner(tiny_package: None) -> None:
    probe = plugins.load("runner", "tiny")()
    assert isinstance(probe, plugins.Runner)
    assert probe.probe() == RunnerProbe(
        available=True, version="1", authenticated=True, detail="tiny"
    )


def test_a_config_may_use_an_installed_type(tiny_package: None, tmp_path: Path) -> None:
    path = tmp_path / "torca.toml"
    path.write_text(CONFIG.format(type="tiny"), encoding="utf-8")
    assert load_config(path).runners["agent"].type == "tiny"


@pytest.mark.usefixtures("tiny_package")
class TestTinyRunnerConformance(RunnerConformance):
    runner_type = "tiny"

    def make_runner(self) -> plugins.Runner:
        runner = plugins.load("runner", "tiny")()
        assert isinstance(runner, plugins.Runner)
        return runner


def test_a_builtin_name_cannot_be_taken_by_a_package() -> None:
    with pytest.raises(plugins.DuplicatePluginError, match="two runner plug-ins named 'fake'"):
        plugins._merge(
            "runner",
            plugins._merge_entry_points("runner", {}, {"fake": "pkg.Other"}),
            {"fake": "a.B"},
        )
    with pytest.raises(plugins.DuplicatePluginError, match="two runner plug-ins named 'x'"):
        plugins._merge_entry_points("runner", {"x": "a.B"}, {"x": "c.D"})


def test_an_entry_point_without_a_class_is_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    info = tmp_path / "torca_runner_bad-1.0.dist-info"
    info.mkdir()
    (info / "METADATA").write_text("Metadata-Version: 2.1\nName: torca-runner-bad\nVersion: 1.0\n")
    (info / "entry_points.txt").write_text("[torca.runners]\nbad = just_a_module\n")
    monkeypatch.syspath_prepend(str(tmp_path))
    with pytest.raises(plugins.PluginLoadError, match="module:Class"):
        plugins._entry_points()


@pytest.mark.parametrize(
    ("type_", "package"),
    [
        ("codex_cli", "torca-runner-codex"),
        ("gemini_cli", "torca-runner-gemini"),
        ("shell", "torca-runner-shell"),
    ],
)
def test_a_moved_type_that_is_not_installed_names_the_package(
    type_: str, package: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delitem(RUNNERS, type_, raising=False)
    path = tmp_path / "torca.toml"
    path.write_text(CONFIG.format(type=type_), encoding="utf-8")

    with pytest.raises(ConfigError) as caught:
        load_config(path)

    assert any(f"#subdirectory=plugins/{package}" in text for _, text in caught.value.problems), (
        caught.value.problems
    )
    with pytest.raises(plugins.UnknownPluginError, match=f"#subdirectory=plugins/{package}"):
        plugins.load("runner", type_)


def test_a_file_with_the_settings_of_a_moved_runner_loads_when_it_is_installed(
    tmp_path: Path,
) -> None:
    """The settings did not change, so a Bridge and its workers upgraded in turn still start."""
    path = tmp_path / "torca.toml"
    path.write_text(
        CONFIG.format(type="shell")
        + 'account = "main"\n[runners.agent.options]\ncommand = ["echo-agent"]\n'
        + '[runners.coder]\ntype = "codex_cli"\n[runners.gem]\ntype = "gemini_cli"\n',
        encoding="utf-8",
    )
    config = load_config(path)
    assert {n: r.type for n, r in config.runners.items() if n != "claude"} == {
        "agent": "shell",
        "coder": "codex_cli",
        "gem": "gemini_cli",
    }
    assert config.runners["agent"].options == {"command": ["echo-agent"]}


def test_the_moved_runners_are_not_in_the_core() -> None:
    import importlib.util

    for module in ("codex_cli", "gemini_cli", "shell", "cli"):
        assert importlib.util.find_spec(f"torca.runners.{module}") is None
