# The `gemini_cli` runner

Runs one headless [Gemini CLI](https://github.com/google-gemini/gemini-cli) session per job. Quota account family:
`google`. Tested version: **0.74.0** (`npm install -g @google/gemini-cli@0.74.0`). `probe` warns about any other
version. The tests replay hand-written events in the format of that version; torca has not yet been run against the
real binary.

## Who can use it

Google replaced Gemini CLI with Antigravity CLI for individual accounts: since 18 June 2026 it
[no longer serves](https://developers.googleblog.com/an-important-update-transitioning-gemini-cli-to-antigravity-cli/)
free, Google AI Pro or Google AI Ultra logins. It still works with:

- a Gemini Code Assist **Standard or Enterprise** login, and
- a **paid** Gemini API key or Gemini Enterprise Agent Platform API key.

torca does not support Antigravity CLI.

## Configuration

```toml
[runners.gemini]
type = "gemini_cli"
repo_settings = "ignore"

[runners.gemini.options]
allowed_tools = ["read_file", "list_directory", "glob", "grep_search", "write_file", "replace",
                 "run_shell_command(uv run pytest)"]
```

### Credentials

- `credentials = "host_login"` (default): the service user's own login in `~/.gemini`. Log in once by running
  `gemini` as that user. The agent gets the real `HOME`, and `~/.gemini` must be writable because tokens are refreshed
  in place. A Code Assist login also needs your Google Cloud project: set `GOOGLE_CLOUD_PROJECT` for the worker and
  list it in `pass_env` in `host.toml`.
- `credentials = "env:NAME"` or `"file:PATH"`: a secret reference to an API key, given to the agent as
  `GEMINI_API_KEY`, with an empty `HOME`.

In Release 1 a worker does not receive the `[runners.<name>]` table, so jobs use `host_login`; `options` do reach it.

### Options

| Key | Default | What it does |
|---|---|---|
| `approval` | `"allowlist"` | `"allowlist"`: only `allowed_tools` run. `"all"`: every tool runs (`--yolo`) |
| `allowed_tools` | read and edit files | tool names; `run_shell_command(<prefix>)` allows commands that start with the prefix |
| `cli_path` | `gemini` on `PATH` | the binary to run |

The default allows **no shell and no web fetch**. A tool call outside the list is refused; the job can still succeed,
and its detail says how many calls were refused. A command prefix is a convenience, not a security boundary: an
allowed test command runs whatever code the repository holds.

**`approval = "all"` needs `bwrap`.** The agent then runs any command as the service user. This runner has no sandbox
of its own (`probe` says so), so use `"all"` only where torca runs the agent inside `bwrap`, or on a machine you can
throw away. Gemini CLI's own container sandbox is not used.

`max_turns` is passed on as `model.maxSessionTurns`. `budget_usd` is not enforced, and no cost is reported.

## What a repository can configure

| `repo_settings` | Repository `GEMINI.md` | Repository `.gemini/`, `.env`, MCP servers, hooks, skills |
|---|---|---|
| `ignore` (default) | not loaded | not loaded |
| `instructions_only` | loaded | not loaded |
| `allow` | loaded | loaded |

For `ignore` and `instructions_only` the runner marks the workspace as untrusted
(`GEMINI_CLI_TRUST_WORKSPACE=false`), turns off extensions, hooks and skills, and ignores `.env` files in the
checkout. With `instructions_only` torca puts every `GEMINI.md` of the checkout in front of the prompt; `@file`
imports in them are not expanded. In an untrusted folder Gemini CLI also disables your own MCP servers.

The settings are in a per-job file next to the workspace (`GEMINI_CLI_SYSTEM_SETTINGS_PATH`), which outranks user and
repository settings. It takes the place of the host's system settings file, so the runner copies that file's content
into it first; the file must be plain JSON (no comments).

The service user's own `~/.gemini` settings and `GEMINI.md` still apply with `host_login`. Your user policies in
`~/.gemini/policies` do not: the job's policy replaces them.

## Outcomes

| What Gemini CLI reports | Outcome |
|---|---|
| a successful result | success |
| HTTP 429, resource exhausted, a used-up quota | `quota_exhausted`, with the reset time when the message gives one |
| exit 41, HTTP 401 or 403, an authentication error | `auth_expired` |
| HTTP 5xx or a network error | infrastructure failure |
| turn limit, any other error result | task failed |
| no result event | infrastructure failure (`no_result`) |

The job's log folder holds `events.jsonl` (the raw events), `result.json` and `agent.log`.
