# Example torca plug-in package

The two ways to extend torca 1.0 from your own package, each tested with torca's published test kits:

| File | What it is | Tested with |
|---|---|---|
| `feeder.py` | a feeder: adds the issues of another system through `torca ticket add --json -` | `torca_testing.feeder` |
| `notify.py` | a notifier: a program behind a `command` channel that posts to a chat webhook | `torca_testing.conformance.NotifierConformance` |

See [Writing plug-ins](../../docs/writing-plugins.md).

## Run the tests

In this folder:

```sh
uv sync --reinstall-package torca
uv run --no-sync pytest
```

This installs torca and `torca-testing` (the test kits, a development dependency) from the repository
around this folder. In your own package, remove `[tool.uv.sources]` from `pyproject.toml` and depend
on the released packages.

## Use the feeder

`issues.json` holds `[{"key": "APP-1", "title": "...", "body": "..."}]`; `app` is a project of your
`torca.toml`. The tickets are added `held`, so approve them before they run:

```sh
uv run --no-sync python feeder.py issues.json --repo app
```

## Use the notifier

In `torca.toml`, with absolute paths, because torca runs the command in an empty temporary folder:

```toml
[notify.channels.chat]
type = "command"
argv = ["python3", "/path/to/notify.py", "--url", "http://127.0.0.1:4210/notify"]
```
