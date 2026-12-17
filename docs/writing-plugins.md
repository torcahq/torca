# Writing plug-ins

You can extend torca from your own repository and test against the suites torca uses itself.

## What a third party can plug in

torca 1.0 loads plug-ins from its own built-in table ([plugin-config.md](plugin-config.md)). It does not load them from
other installed packages (no entry points). So from your own package you have two ways in:

| You want | Write | Test it with |
|---|---|---|
| tickets from another system (Linear, Jira, …) | a **feeder**: a program that calls `torca ticket add --json -` | `torca.testing.feeder` |
| notices in another place (a chat, a pager) | a **program** behind a `command` notification channel | `NotifierConformance` |

A forge or a built-in notifier is a module inside torca, contributed by pull request, and passes `ForgeConformance` or
`NotifierConformance`.

[`examples/plugin`](../examples/plugin/README.md) is a complete package with a feeder, a notifier program and their
tests. torca's CI runs it.

## The public test API

```python
from torca.testing.conformance import SUITE_VERSION, ForgeConformance, NotifierConformance
from torca.testing.feeder import assert_idempotent_import, temp_bridge
```

The names in `__all__` of `torca.testing.conformance` and `torca.testing.feeder` are stable while `SUITE_VERSION` is
`"1"`: none is removed or renamed, and no suite gains a required hook or changes the signature of one. A suite may gain
tests that check what its Protocol already requires, so a torca upgrade can find a fault in your plug-in. Anything else
changes `SUITE_VERSION`. Other names under `torca.testing` may change in any release.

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

from torca.testing.feeder import assert_idempotent_import, temp_bridge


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
