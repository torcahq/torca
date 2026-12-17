"""torca repos and promote keys in ``torca.toml`` and ``host.toml``."""

from pathlib import Path
from typing import Any

import pytest
from pydantic import ValidationError

from torca.config.load import ConfigError, load_config
from torca.config.schema import HostConfig, TorcaConfig

REPO = "https://github.com/example-org/app.git"


def make(projects: dict[str, Any], **publishers: dict[str, Any]) -> TorcaConfig:
    tables = {"github": {"type": "github"}, "store": {"type": "repos"}, **publishers}
    return TorcaConfig.model_validate({"publishers": tables, "projects": projects})


def problems(error: pytest.ExceptionInfo[ValidationError]) -> list[tuple[str, str]]:
    return [(".".join(map(str, e["loc"])), e["msg"]) for e in error.value.errors()]


def test_repos_publisher_type_accepted():
    cfg = make(
        {
            "app": {
                "repo": REPO,
                "publisher": "store",
                "promote": "on_pass",
                "promote_via": "github",
            },
            "old": {"repo": REPO, "publisher": "github"},
        },
        repos={"type": "repos"},
    )
    assert cfg.publishers["store"].type == "repos"
    assert cfg.projects["app"].promote == "on_pass"
    assert cfg.projects["app"].promote_via == "github"
    assert cfg.projects["old"].promote == "manual"
    assert cfg.projects["old"].promote_via is None
    assert cfg.repos.ssh_host is None
    assert cfg.repos.path is None
    repos = TorcaConfig.model_validate({"repos": {"ssh_host": "git@bridge", "path": "~/r"}}).repos
    assert (repos.ssh_host, repos.path) == ("git@bridge", "~/r")


@pytest.mark.parametrize("key", ["token", "read_token"])
def test_repos_publisher_with_token_refused(key):
    with pytest.raises(ValidationError, match="takes no token or read_token"):
        make({}, store={"type": "repos", key: "env:TORCA_FAKE_TOKEN"})
    assert make({}, gh={"type": "github", key: "env:TORCA_FAKE_TOKEN"})


def test_promote_via_must_be_github():
    project = {"repo": REPO, "publisher": "store"}
    with pytest.raises(ValidationError) as error:
        make({"app": {**project, "promote_via": "store"}})
    assert problems(error) == [
        (
            "projects.app.promote_via",
            'publisher "store" must have type = "github", "gitea" or "gitlab"',
        )
    ]
    with pytest.raises(ValidationError) as error:
        make({"app": {**project, "promote_via": "nope"}})
    assert problems(error) == [
        (
            "projects.app.promote_via",
            'unknown publisher "nope": there is no [publishers.nope] table',
        )
    ]
    assert make({"app": {**project, "promote_via": "github"}}).projects["app"].promote == "manual"


def test_on_pass_requires_repos_and_promote_via():
    with pytest.raises(ValidationError) as error:
        make(
            {
                # Two problems in one project, one in another: one error each.
                "a": {"repo": REPO, "publisher": "github", "promote": "on_pass"},
                "b": {"repo": REPO, "publisher": "fake", "promote_via": "github"},
                "c": {"repo": REPO, "publisher": "store", "promote": "on_pass"},
            }
        )
    needs_repos = 'needs the project\'s publisher to have type = "repos"'
    assert problems(error) == [
        ("projects.a.promote", needs_repos),
        ("projects.a.promote_via", 'required when promote = "on_pass"'),
        ("projects.b.promote_via", needs_repos),
        ("projects.c.promote_via", 'required when promote = "on_pass"'),
    ]


def test_promote_errors_through_the_loader(tmp_path: Path):
    file = tmp_path / "torca.toml"
    file.write_text(
        '[publishers.github]\ntype = "github"\n'
        '[projects.app]\nrepo = "example-org/app"\npublisher = "github"\npromote = "on_pass"\n',
        encoding="utf-8",
    )
    with pytest.raises(ConfigError) as error:
        load_config(file)
    assert [path for path, _ in error.value.problems] == [
        "projects.app.promote",
        "projects.app.promote_via",
    ]


def test_host_repos_keys():
    assert HostConfig.model_validate({}).repos.ssh_key is None
    assert HostConfig.model_validate({}).repos.ssh_command is None
    host = HostConfig.model_validate(
        {"repos": {"ssh_key": "~/.ssh/torca", "ssh_command": "ssh -o BatchMode=yes"}}
    )
    assert host.repos.ssh_key == "~/.ssh/torca"
    assert host.repos.ssh_command == "ssh -o BatchMode=yes"
    with pytest.raises(ValidationError):
        HostConfig.model_validate({"repos": {"ssh_port": 22}})
    with pytest.raises(ValidationError):
        HostConfig.model_validate({"repos": {"ssh_key": ""}})
