"""Plug-ins validate the keys of their own config tables (SPEC R8)."""

from pathlib import Path

import pytest
from pydantic import ValidationError

from torca.config.load import ConfigError, load_config
from torca.config.schema import ChannelConfig, PublisherConfig, TorcaConfig
from torca.notifiers.command import CommandNotifier


def test_command_channel_still_needs_argv() -> None:
    with pytest.raises(ValidationError, match='a "command" channel needs argv'):
        ChannelConfig.model_validate({"type": "command"})
    with pytest.raises(ValidationError, match='a "command" channel needs argv'):
        ChannelConfig.model_validate({"type": "command", "argv": [""]})
    channel = ChannelConfig.model_validate({"type": "command", "argv": ["notify-send", "{title}"]})
    assert isinstance(channel.plugin_config, CommandNotifier.Config)
    assert channel.plugin_config.argv == ["notify-send", "{title}"]


def test_stdout_rejects_argv() -> None:
    with pytest.raises(ValidationError, match='argv is only for a "command" channel'):
        ChannelConfig.model_validate({"type": "stdout", "argv": ["x"]})
    assert ChannelConfig.model_validate({"type": "stdout"}).plugin_config is None


def test_unknown_channel_type_refused() -> None:
    with pytest.raises(ValidationError, match="unknown notifier type 'pager'; available: command"):
        TorcaConfig.model_validate({"notify": {"channels": {"c": {"type": "pager"}}}})


def test_plugin_config_extra_key_refused(tmp_path: Path) -> None:
    path = tmp_path / "torca.toml"
    path.write_text(
        '[notify.channels.ops]\ntype = "command"\nargv = ["notify-send"]\ncolour = "red"\n'
        '[notify.channels.out]\ntype = "stdout"\nlevel = "info"\n',
        encoding="utf-8",
    )
    with pytest.raises(ConfigError) as caught:
        load_config(path)
    assert ("notify.channels.ops.colour", "unknown key") in caught.value.problems
    assert ("notify.channels.out.level", "unknown key") in caught.value.problems


def test_command_argv_keeps_strict_types() -> None:
    with pytest.raises(ValidationError, match=r"channels\.c\.argv"):
        TorcaConfig.model_validate(
            {"notify": {"channels": {"c": {"type": "command", "argv": "notify-send"}}}}
        )


def test_publisher_type_from_table() -> None:
    for name in ("github", "repos", "fake"):
        assert PublisherConfig.model_validate({"type": name}).type == name
    with pytest.raises(ValidationError, match="unknown publisher type 'gitlab'; available: fake"):
        PublisherConfig.model_validate({"type": "gitlab"})
    # No built-in publisher declares a Config, so any key beyond the common ones is unknown.
    with pytest.raises(ValidationError) as caught:
        TorcaConfig.model_validate({"publishers": {"p": {"type": "github", "owner": "x"}}})
    [error] = caught.value.errors()
    assert error["type"] == "extra_forbidden"
    assert error["loc"] == ("publishers", "p", "owner")
    # The rules of Release 1 still hold.
    with pytest.raises(ValidationError, match="takes no token"):
        PublisherConfig.model_validate({"type": "repos", "token": "env:TOKEN"})
