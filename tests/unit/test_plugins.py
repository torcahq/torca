"""The built-in plug-in table: names, lazy loading and errors (SPEC §5, R31)."""

import subprocess
import sys
import types
from pathlib import Path

import pytest

from torca import plugins
from torca.plugins import (
    NOTIFIERS,
    PUBLISHERS,
    RUNNERS,
    TRACKERS,
    PluginLoadError,
    UnknownPluginError,
    available,
    load,
)


def test_builtin_table_lists_types() -> None:
    assert available("tracker") == ["tickets"]
    # Runners are added by their own tickets: check these are listed, not the whole (growing) list.
    assert {"claude_agent", "fake", "shell"} <= set(available("runner"))
    assert available("runner") == sorted(available("runner"))
    assert {"fake", "github", "repos"} <= set(available("publisher"))
    assert available("publisher") == sorted(available("publisher"))
    # Inclusive: each plug-in adds itself (its own tests check that); listing them all here made
    # every new notifier or forge conflict with every other.
    assert {"command", "fake", "smtp", "stdout", "webhook"} <= set(available("notifier"))
    assert available("notifier") == sorted(available("notifier"))
    assert set(TRACKERS) == {"tickets"}
    assert {"claude_agent", "fake", "shell"} <= set(RUNNERS)
    assert {"github", "repos", "fake"} <= set(PUBLISHERS)
    assert {"stdout", "command", "smtp", "fake", "webhook"} <= set(NOTIFIERS)


def test_tables_filled_at_import() -> None:
    """Direct readers of the tables see every built-in without calling ``available``/``load``."""
    code = (
        "import sys\n"
        "from torca.plugins import NOTIFIERS, PUBLISHERS, RUNNERS\n"
        "ok = {'claude_agent', 'fake'} <= set(RUNNERS)"
        " and {'github', 'repos', 'fake'} <= set(PUBLISHERS)"
        " and {'stdout', 'command', 'smtp', 'fake'} <= set(NOTIFIERS)\n"
        "bad = [m for m in sys.modules if m.startswith(('torca.runners.',"
        " 'torca.publishers.', 'torca.notifiers.')) or m == 'claude_agent_sdk']\n"
        "sys.exit(0 if ok and not bad else 1)\n"
    )
    done = subprocess.run([sys.executable, "-I", "-c", code], check=False)  # noqa: S603
    assert done.returncode == 0


def test_available_imports_nothing() -> None:
    code = (
        "import sys, torca.plugins as p\n"
        "[p.available(k) for k in ('tracker','runner','publisher','notifier')]\n"
        "bad = [m for m in sys.modules if m.startswith(('torca.runners.', 'torca.trackers',"
        " 'torca.publishers.', 'torca.notifiers.')) or m == 'claude_agent_sdk']\n"
        "sys.exit(1 if bad else 0)\n"
    )
    done = subprocess.run([sys.executable, "-I", "-c", code], check=False)  # noqa: S603
    assert done.returncode == 0


@pytest.mark.parametrize("kind", ["tracker", "runner", "publisher", "notifier"])
def test_unknown_type_lists_available(kind: plugins.PluginKind) -> None:
    with pytest.raises(UnknownPluginError) as info:
        load(kind, "nope")
    message = str(info.value)
    assert "'nope'" in message
    for name in available(kind):
        assert name in message


def test_unknown_kind() -> None:
    with pytest.raises(UnknownPluginError, match="runner"):
        available("widget")  # type: ignore[arg-type]


def test_lazy_load(monkeypatch: pytest.MonkeyPatch) -> None:
    # The fake runner is implemented later; stand in for its module.
    class FakeRunner:
        pass

    module = types.ModuleType("torca.runners.fake")
    module.FakeRunner = FakeRunner  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "torca.runners.fake", module)
    for name in ("claude_agent_sdk", "torca.runners.claude_agent"):
        monkeypatch.delitem(sys.modules, name, raising=False)

    assert load("runner", "fake") is FakeRunner

    assert "claude_agent_sdk" not in sys.modules
    assert "torca.runners.claude_agent" not in sys.modules


def test_missing_module_is_a_load_error(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(RUNNERS, "ghost", "torca.runners.no_such_module.Ghost")
    with pytest.raises(PluginLoadError, match="ghost"):
        load("runner", "ghost")


def test_missing_class_is_a_load_error(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(RUNNERS, "ghost", "torca.paths.NoSuchClass")
    with pytest.raises(PluginLoadError, match="NoSuchClass"):
        load("runner", "ghost")


def test_plugins_discovered() -> None:
    """The tables come from ``PLUGIN_NAME`` in the plug-in packages, plus the explicit fakes."""
    assert (
        plugins._discover("torca.notifiers").items()
        >= {
            "command": "torca.notifiers.command.CommandNotifier",
            "smtp": "torca.notifiers.smtp.SmtpNotifier",
            "stdout": "torca.notifiers.stdout.StdoutNotifier",
            "webhook": "torca.notifiers.webhook.WebhookNotifier",
        }.items()
    )
    assert (
        plugins._discover("torca.publishers").items()
        >= {
            "github": "torca.publishers.github.GithubPublisher",
            "repos": "torca.publishers.repos.ReposPublisher",
        }.items()
    )
    # Sub-packages are included.
    runners = plugins._discover("torca.runners")
    assert runners["claude_agent"] == "torca.runners.claude_agent.runner.ClaudeAgentRunner"
    assert runners["shell"] == "torca.runners.shell.ShellRunner"
    kinds: tuple[plugins.PluginKind, ...] = ("runner", "publisher", "notifier")
    for kind in kinds:
        for name in available(kind):
            assert getattr(load(kind, name), "PLUGIN_NAME", name) == name


def test_duplicate_plugin_name_fails(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    root = tmp_path
    package = root / "dupe_plugins_pkg"
    (package / "sub").mkdir(parents=True)
    (package / "__init__.py").write_text("")
    (package / "sub" / "__init__.py").write_text("")
    (package / "one.py").write_text('class One:\n    PLUGIN_NAME = "pager"\n')
    (package / "sub" / "two.py").write_text('class Two:\n    PLUGIN_NAME = "pager"\n')
    monkeypatch.syspath_prepend(str(root))
    with pytest.raises(plugins.DuplicatePluginError, match="two plug-ins named 'pager'") as caught:
        plugins._discover("dupe_plugins_pkg")
    assert "dupe_plugins_pkg.one.One" in str(caught.value)
    assert "dupe_plugins_pkg.sub.two.Two" in str(caught.value)
    with pytest.raises(plugins.DuplicatePluginError, match="two runner plug-ins named 'fake'"):
        plugins._merge("runner", {"fake": "a.B"}, {"fake": "c.D"})


@pytest.mark.parametrize(
    "source",
    ['PLUGIN_NAME = "shell"\n', 'PLUGIN_NAME: str = "shell"\n', 'PLUGIN_NAME = NAME = "shell"\n'],
)
def test_module_level_plugin_name_fails(tmp_path: Path, source: str) -> None:
    module = tmp_path / "shell.py"
    module.write_text(source + "\n\nclass ShellRunner:\n    pass\n")
    with pytest.raises(PluginLoadError, match="set PLUGIN_NAME inside the plug-in class") as caught:
        plugins._declared_plugins(module)
    assert str(module) in str(caught.value)
