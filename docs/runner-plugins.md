# Where the runners went

The Codex, Gemini and `shell` runners are no longer part of the `torca` package. Each is a package of this repository
that you install when you want it:

| Runner `type` | Install | Document |
|---|---|---|
| `codex_cli` | `pip install torca-runner-codex` | [Codex CLI](../plugins/torca-runner-codex/docs/runner-codex.md) |
| `gemini_cli` | `pip install torca-runner-gemini` | [Gemini CLI](../plugins/torca-runner-gemini/docs/runner-gemini.md) |
| `shell` | `pip install torca-runner-shell` | [Any command](../plugins/torca-runner-shell/docs/runners-shell.md) |

The settings did not change. A `[runners.<name>]` with one of these types works as before once the package is
installed, on the Bridge and on every worker that runs it. Without the package, `torca config validate` and every
command that reads the file stop with an error that names it, for example
`runner type "codex_cli" is not installed: pip install torca-runner-codex`.

`claude_agent` and `merge` stay in `torca` (`pip install "torca[claude]"`). So does the base class of the runners that
start a child process, `torca.runners.stream.StreamRunner` ([runners-stream.md](runners-stream.md)), because
`claude_agent` is built on it. The output classifier of `shell` (`torca.runners.cli`) moved with it, to
`torca_runner_shell.classify`.

No store table changed. How a package registers its runner is in [writing-plugins.md](writing-plugins.md#runner-packages).
