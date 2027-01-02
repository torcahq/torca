# Where the runners went

The Codex, Gemini and `shell` runners are no longer part of the `torca` package. Each is a package of this repository
that you install when you want it:

| Runner `type` | Package | Document |
|---|---|---|
| `codex_cli` | `torca-runner-codex` | [Codex CLI](../plugins/torca-runner-codex/docs/runner-codex.md) |
| `gemini_cli` | `torca-runner-gemini` | [Gemini CLI](../plugins/torca-runner-gemini/docs/runner-gemini.md) |
| `shell` | `torca-runner-shell` | [Any command](../plugins/torca-runner-shell/docs/runners-shell.md) |

The package must be in the environment torca itself runs in. `uv tool install` gives torca an environment of its own, so a
plain `pip install` elsewhere does not reach it; name the package with `--with` instead. The packages are not on PyPI yet,
so install both from the repository, with the same `<ref>` (a release tag, such as `v1.10.0`):

```sh
uv tool install --force --python 3.12 'torca-cli @ git+https://github.com/torcahq/torca@<ref>' \
  --with 'torca-runner-codex @ git+https://github.com/torcahq/torca@<ref>#subdirectory=plugins/torca-runner-codex'
```

## Use another agent

Claude is built in and is the agent of every ticket until you say otherwise. To use another one, for example Codex:

1. Install its package next to torca, as above, on the Bridge and on each worker that should run it. Install the agent's own
   program there too and log in to it (`codex login`).
2. Name it in `torca.toml`, on the Bridge and on those workers:

   ```toml
   [runners.codex]
   type = "codex_cli"
   ```

3. Restart torca on those machines (`torca down`, then `torca up` with the options you use, or the services), and check each
   worker with `torca worker check --probe`.
4. Choose where it is used. Set the model too: the default, `sonnet`, is a Claude model. For one repository that torca
   knows already:

   ```sh
   torca repo set app --set runner=codex --set model=<a model of that agent>
   ```

   For every ticket, in the Bridge's `torca.toml`, then restart the Bridge:

   ```toml
   [defaults]
   runner = "codex"
   model = "<a model of that agent>"
   ```

To go back to Claude, run `torca repo set app --unset runner --unset model`, or take the two lines out again. Both agents
can stay installed.

Claude is the only agent torca has been run with for real work. The Codex and Gemini runners are tested against recorded
or hand-written output only: try them on a small repository first.

## Upgrading a machine that uses one of them

Install torca **with** the package once by hand, as above, before you use `torca worker upgrade`. A plain upgrade from a
version that still had these runners brings no package: `torca worker check` then fails on the configuration and the
upgrade rolls back, each time. `torca worker upgrade --version <version>` keeps the
`--with` packages with their source, and takes these packages from the tag of the new version. A
`uv tool install --force` by hand drops every package that you do not name again.

## What stayed the same

The settings did not change. A `[runners.<name>]` with one of these types works as before once the package is
installed, on the Bridge and on every worker that runs it. Without the package, `torca config validate` and every
command that reads the file stop with an error that names it, for example
`runner type "codex_cli" is not installed: install it together with torca-cli from the repository, …`.

`claude_agent` and `merge` stay in `torca-cli`. So does the base class of the runners that
start a child process, `torca.runners.stream.StreamRunner` ([runners-stream.md](runners-stream.md)), because
`claude_agent` is built on it. The output classifier of `shell` (`torca.runners.cli`) moved with it, to
`torca_runner_shell.classify`.

No store table changed. How a package registers its runner is in [writing-plugins.md](writing-plugins.md#runner-packages).
