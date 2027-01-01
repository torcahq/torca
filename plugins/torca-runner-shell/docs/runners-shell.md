# The `shell` runner: bring your own agent

The `shell` runner runs any command as the agent. The command edits the repository checkout it is started in; torca
then commits, verifies and publishes the result as it does for every other runner. Use it for an agent tool torca has
no runner for, or for your own script.

## Configuration

```toml
[runners.mine]
type = "shell"
options.command = ["python3", "/opt/agents/echo_agent.py"]
```

| Option | Meaning |
|---|---|
| `command` | The agent's argv, a list. No shell is involved: write `["bash", "-c", "…"]` if you want one. |
| `keep_home` | `true` runs the command with the service user's real `HOME` (for a tool that keeps its login there). Default `false`: an empty `HOME` inside the job folder. Runner config only. |
| `env` | Variables for the command, each a secret reference: `env = { AGENT_API_KEY = "env:AGENT_API_KEY" }` or `"file:/path"` (mode 0600). Runner config only. |

The Bridge sends its own `command` with each job, so the path in it must exist on every worker that takes the job.

A job's runner options override `command`. They cannot set `keep_home` or `env`: those decide which of the worker's
secrets and files the agent gets, so only the runner's own config sets them.

**Workers do not have that config yet.** In this release a worker builds the runner without its `[runners.<name>]`
table, so `keep_home` and `env` have no effect on jobs. To give a wrapped tool its key, set the variable in the
worker's environment and name it in `pass_env` in the worker's `host.toml`:

```toml
pass_env = ["SOME_AGENT_API_KEY"]
```

`pass_env` applies to every job on that worker, and torca does not register these values for redaction: only well-known
token shapes are removed from logs.

A worker's health check reports the runner as available when
`command[0]` is found on `PATH`; whether the tool is logged in cannot be told without running it.

## What the command gets

The command starts in the repository checkout, in its own process group, with the scrubbed job environment (see
[security limits](../../../docs/operations.md#security-limits)) plus:

| Variable | Value |
|---|---|
| `TORCA_PROMPT_FILE` | A UTF-8 file with the prompt. |
| `TORCA_WORKSPACE` | The repository checkout (also the working directory). |
| `TORCA_RESULT_FILE` | Where the command may write its result file. |
| `TORCA_MODEL` | The ticket's model, or empty. |
| `TORCA_TIMEOUT_S` | The time limit in seconds; torca stops the whole process group after it. |

Both output streams go, redacted, to `logs/agent.log` of the job. A line that starts with `TORCA_PROGRESS ` (with the
space) is also reported as a progress event, cut to 200 characters.

## The result file

The command should write a JSON object to `$TORCA_RESULT_FILE` before it exits:

```json
{
  "schema": "torca.shellresult/1",
  "outcome": "success",
  "detail": "one line for the ticket",
  "summary_md": "What was changed, in Markdown.",
  "usage": {"input_tokens": 1200, "output_tokens": 300, "cost_usd": 0.42, "turns": 5},
  "quota": {"resets_at": "2026-12-17T18:00:00Z", "utilization": 0.97}
}
```

Only `outcome` is required. It is one of `success`, `no_changes`, `task_failed`, `timeout`, `infra_failure`,
`quota_exhausted` and `auth_expired`. `quota.utilization` is the used fraction of the provider's window (0..1);
`quota.resets_at` is when a `quota_exhausted` limit lifts (if it is missing, torca looks for a time in `detail` and the
output).

- A valid result file decides the outcome, whatever the exit code.
- A result file torca cannot read (not JSON, an unknown key or outcome, a wrong `schema`) is an `infra_failure` with
  the detail `bad result file: …`.
- Without a result file, the outcome comes from the exit code and the output, in this order: `timeout` (torca
  stopped the command), `auth_expired`, `quota_exhausted` or `infra_failure` when the end of the output matches a
  pattern of `src/torca_runner_shell/patterns/shell.toml` (only for a non-zero exit), `infra_failure` for exit 126 or 127
  (the command could not be run) or a signal, `task_failed` for any other non-zero exit, and `success` for exit 0. A run that exits 0 is a
  `success` even if its output mentions, say, a rate limit, so that such text does not pause the runner.

A wrapper that always writes a result file gives the most precise outcomes, usage and quota pauses.

## A minimal agent

[`examples/agents/echo_agent.py`](../../../examples/agents/echo_agent.py) uses only the standard library: it reads the
prompt, writes `ECHO.md` into the checkout and reports success.

## Wrapping another agent tool

Most agent tools have a non-interactive mode that takes a prompt and edits the current directory. Wrap one in a small
script that runs it and translates its exit code and output into a result file. The tool name `some-agent` and its
flags below stand for whichever tool you use:

```python
#!/usr/bin/env python3
import json, os, subprocess, sys

prompt_file = os.environ["TORCA_PROMPT_FILE"]
cmd = ["some-agent", "--non-interactive", "--message-file", prompt_file]
if os.environ.get("TORCA_MODEL"):
    cmd += ["--model", os.environ["TORCA_MODEL"]]
proc = subprocess.run(cmd, capture_output=True, text=True)
sys.stdout.write(proc.stdout)
sys.stderr.write(proc.stderr)

if proc.returncode == 0:
    result = {"outcome": "success", "detail": "some-agent finished"}
elif "usage limit" in proc.stderr.lower():
    result = {"outcome": "quota_exhausted", "detail": proc.stderr.strip()[-300:]}
else:
    result = {"outcome": "task_failed", "detail": f"some-agent exited with {proc.returncode}"}
result["schema"] = "torca.shellresult/1"
with open(os.environ["TORCA_RESULT_FILE"], "w") as f:
    json.dump(result, f)
```

```toml
[runners.some_agent]
type = "shell"
options.command = ["python3", "/opt/agents/some_agent_wrapper.py"]
```

The tool's key comes from the worker's `pass_env`, as described under [Configuration](#configuration).

A wrapper that prints the tool's own progress as `TORCA_PROGRESS …` lines makes the run visible while it works.
