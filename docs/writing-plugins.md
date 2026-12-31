# Writing plug-ins

You can extend torca from your own repository and test against the suites torca uses itself.

## What a third party can plug in

torca loads trackers, publishers and notifiers from its own built-in table ([plugin-config.md](plugin-config.md)), and
**runners, forges and trackers** also from installed packages (below). For the rest, from your own package you have two ways in:

| You want | Write | Test it with |
|---|---|---|
| tickets from another system (Linear, Jira, …) | a **feeder**: a program that calls `torca ticket add --json -` | `torca_testing.feeder` |
| notices in another place (a chat, a pager) | a **program** behind a `command` notification channel | `NotifierConformance` |

A forge or a built-in notifier is a module inside torca, contributed by pull request, and passes `ForgeConformance` or
`NotifierConformance`.

[`examples/plugin`](../examples/plugin/README.md) is a complete package with a feeder, a notifier program and their
tests. torca's CI runs it.

## Runner packages

A runner is a package that torca finds by an entry point. The Codex, Gemini and `shell` runners are such packages in this
repository, and `plugins/torca-runner-codex` is the example to copy:

```
plugins/torca-runner-codex/
  pyproject.toml            its own build, depends on `torca-cli`
  src/torca_runner_codex/   the runner (runner.py); __init__.py exports the class
  tests/                    its tests, fixtures and a RunnerConformance class
  docs/runner-codex.md      its document
```

The entry point is the whole registration; its name is the `type` of `[runners.<name>]`:

```toml
[project.entry-points."torca.runners"]
codex_cli = "torca_runner_codex.runner:CodexCliRunner"
```

- torca reads the entry points when it starts and imports the package only when a job or a probe uses the type, so an
  installed runner costs nothing until used. A name that a built-in runner or another package already uses is refused
  at start-up, naming both.
- The class implements `torca.plugins.Runner` (`probe`, `credentials`, `run`), and may declare a nested pydantic
  `Config` model for its keys ([plugin-config.md](plugin-config.md)). A package may import `torca.contracts`,
  `torca.plugins`, and, for a runner that starts a child process, `torca.runners.stream` (`StreamRunner`, see
  [runners-stream.md](runners-stream.md)) and `torca.host.process`.
- Install the package next to torca, on the Bridge (for `torca config validate`) and on every worker that runs it.
  A `[runners.<name>]` whose `type` is a runner of this repository that is not installed is a config error that names
  the package (`torca-runner-codex`) and says how to install it.
- Add the package `torca-testing` (import name `torca_testing`, `plugins/torca-testing/`) to your development
  dependencies: the suites, fakes and `feeder` helpers live there, not in the torca wheel. `torca.testing` is a thin
  module that stays for one release ([removed-testing.md](removed-testing.md)).
- To test it, subclass `RunnerConformance` (`probe`, `credentials`, listing and loading; it needs no agent installed)
  and test `run` against a stub of the agent, as `tests/test_codex_cli.py` does.

```python
from torca_testing.conformance import RunnerConformance


class TestCodexConformance(RunnerConformance):
    runner_type = "codex_cli"

    def make_runner(self):
        return CodexCliRunner(environ={"PATH": "/nonexistent"})
```

From a checkout of this repository, `uv sync` installs the packages of `plugins/` (they are workspace members), and
`uv run pytest plugins` tests them.

## Forge and tracker packages

A **forge** is a publisher that also opens, checks and merges pull requests (`torca.forges.Forge`). It is registered
like a runner, in the group `torca.publishers`; the name is the `type` of `[publishers.<name>]`.
`plugins/torca-forge-gitlab` is the example:

```toml
[project.entry-points."torca.publishers"]
gitlab = "torca_forge_gitlab.publisher:GitlabPublisher"
```

A **tracker** is registered in `torca.trackers`; the name is the `type` of `[trackers.<name>]`, and the keys of the table
other than `type` go to the class's nested `Config` model ([plugin-config.md](plugin-config.md)). A tracker that needs
a deployment of its own on the Bridge, as the GitHub Issues feeder does, names its Prefect flow in a second group. The
Bridge serves it, on the intake interval with a concurrency limit of 1, when a tracker of that type is configured:

```toml
[project.entry-points."torca.trackers"]
github_issues = "torca_tracker_github_issues.tracker:GithubIssuesTracker"

[project.entry-points."torca.tracker_flows"]
github_issues = "torca_tracker_github_issues.flow:github_issues"
```

A forge package passes `torca_testing.conformance.forge.ForgeConformance`. A `type` of a package of this repository
that is not installed is a config error that names the package ([forge-plugins.md](forge-plugins.md)).

## The public test API

```python
from torca_testing.conformance import (
    SUITE_VERSION,
    ForgeConformance,
    NotifierConformance,
    RunnerConformance,
)
from torca_testing.feeder import assert_idempotent_import, temp_bridge
```

The names in `__all__` of `torca_testing.conformance` and `torca_testing.feeder` are stable while `SUITE_VERSION` is
`"1"`: none is removed or renamed, and no suite gains a required hook or changes the signature of one. A suite may gain
tests that check what its Protocol already requires, so a torca upgrade can find a fault in your plug-in. Anything else
changes `SUITE_VERSION`. Other names under `torca_testing` may change in any release.

The conformance suites need `pytest`, which torca does not install: add it to your development dependencies.

## Feeders

Give every item an `external_ref` that never changes, such as `example-tracker:APP-1`. Adding the same `external_ref`
again leaves the existing ticket as it is, so a feeder may send all open items on every run. Start the reference with
the name of your system, because all feeders share one set of references.

```sh
echo '{"title": "Fix the login page", "repo": "app", "external_ref": "example-tracker:APP-1", "held": true}' \
  | torca ticket add --json -
```

`repo` is the name of a project of `torca.toml`. torca prints one result line per input line and exits non-zero if a
line failed. Text from another system reaches an agent as its task: unless you trust everyone who can write it, add
the tickets with `"held": true` and approve them yourself.

To test a feeder, `temp_bridge` sets up a throwaway Bridge (a config and an empty ticket store, no server), and
`assert_idempotent_import` runs your feeder twice. It fails if the first run adds nothing, a ticket has no
`external_ref`, or the second run adds a ticket.

```python
import subprocess
import sys

from torca_testing.feeder import assert_idempotent_import, temp_bridge


def test_feeder(tmp_path):
    bridge = temp_bridge(tmp_path, projects=["app"])

    def feed():
        subprocess.run([sys.executable, "my_feeder.py"], env=bridge.env, check=True)

    assert_idempotent_import(feed, bridge.store)
```

## Notifier programs

A `command` channel runs your program once per notice:

```toml
[notify.channels.chat]
type = "command"
argv = ["python3", "/path/to/notify.py", "--url", "http://127.0.0.1:4210/notify"]
```

- The title, severity and kind are in `TORCA_NOTIFY_TITLE`, `TORCA_NOTIFY_SEVERITY` and `TORCA_NOTIFY_KIND`; the
  Markdown body is on standard input. `{title}` and `{severity}` in `argv` are replaced too.
- Exit with 0 only when the message was delivered.
- The program gets almost none of torca's environment: pass settings in `argv`, and read secrets from a file.
- Give up on your own after a few seconds. The suite fails a `send` that takes longer than 10 seconds.

To test it, run `NotifierConformance` against `CommandNotifier` with your program as `argv`, and a fake endpoint on
`127.0.0.1` that refuses, answers 500 and does not answer. See
[`test_notify.py`](../examples/plugin/tests/test_notify.py).

## Forges

[forges.md](forges.md#testing-a-forge) lists the hooks of `ForgeConformance`.
