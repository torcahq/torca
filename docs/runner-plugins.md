# Where the runners went

The Codex, Gemini and `shell` runners are no longer part of the `torca` package. Each is a package of this repository
that you install when you want it:

| Runner `type` | Package | Document |
|---|---|---|
| `codex_cli` | `torca-runner-codex` | [Codex CLI](../plugins/torca-runner-codex/docs/runner-codex.md) |
| `gemini_cli` | `torca-runner-gemini` | [Gemini CLI](../plugins/torca-runner-gemini/docs/runner-gemini.md) |
| `shell` | `torca-runner-shell` | [Any command](../plugins/torca-runner-shell/docs/runners-shell.md) |

The package must be in the environment torca itself runs in. `uv tool install` gives torca an environment of its own, so a
plain `pip install` elsewhere does not reach it; name the package with `--with` instead:

```sh
uv tool install --force --python 3.12 'torca-cli[claude]' --with torca-runner-codex
```

A release publishes the packages with the same version as torca, and each needs exactly that torca. To install from the
repository, use the same `<ref>` for both:

```sh
uv tool install --force --python 3.12 'torca-cli[claude] @ git+https://github.com/torcahq/torca@<ref>' \
  --with 'torca-runner-codex @ git+https://github.com/torcahq/torca@<ref>#subdirectory=plugins/torca-runner-codex'
```

## Upgrading a machine that uses one of them

Install torca **with** the package once by hand, as above, before you use `torca worker upgrade`. A plain upgrade from a
version that still had these runners brings no package: `torca worker check` then fails on the configuration and the
upgrade rolls back, each time. Later upgrades with `torca worker upgrade` keep the `--with` packages. A
`uv tool install --force` by hand drops every package that you do not name again.

## What stayed the same

The settings did not change. A `[runners.<name>]` with one of these types works as before once the package is
installed, on the Bridge and on every worker that runs it. Without the package, `torca config validate` and every
command that reads the file stop with an error that names it, for example
`runner type "codex_cli" is not installed: add --with torca-runner-codex to the uv tool install of torca-cli, …`.

`claude_agent` and `merge` stay in `torca-cli` (`pip install "torca-cli[claude]"`). So does the base class of the runners that
start a child process, `torca.runners.stream.StreamRunner` ([runners-stream.md](runners-stream.md)), because
`claude_agent` is built on it. The output classifier of `shell` (`torca.runners.cli`) moved with it, to
`torca_runner_shell.classify`.

No store table changed. How a package registers its runner is in [writing-plugins.md](writing-plugins.md#runner-packages).
