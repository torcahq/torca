# Agent SDK spike (M0-E2-S4)

Throwaway scripts that check how the Claude Agent SDK behaves on a real worker logged in to Claude.
The results are in [`docs/agent-sdk-notes.md`](../../docs/agent-sdk-notes.md); the scrubbed message
streams are in `tests/fixtures/runner_output/claude_agent/`. Nothing here is shipped or imported by
torca.

## Set-up

The SDK lives in its own virtual environment, never in torca's:

```sh
uv venv --python 3.12 spike/sdk/.venv
uv pip install --python spike/sdk/.venv/bin/python -r spike/sdk/requirements.txt
uv sync            # torca's own environment, for Prefect (in_flow.py only)
```

Run everything from the repository root, with `ANTHROPIC_API_KEY` unset (the subscription login is
what is tested). Outputs go to `spike/sdk/out/` (git-ignored); they are raw and may contain home
paths and session ids.

## Scripts

| Script | What it does |
|---|---|
| `run_case.py --case NAME --out DIR [--cwd DIR] [options]` | One SDK `query()` per call. Writes `messages.jsonl` (every message the bundled CLI sent, as received, plus `_sdk_class`), `summary.json` (options, timings, result fields, the credential file's mtime and sha256 before and after, never its content) and `stderr.txt`. Cases: `success`, `max_turns`, `budget`, `budget_tools`, `invalid_key`, `long_sleep`, `edit_and_test`, `instructions`, `tools_d9`, `docker_then_sleep`; flags override model, limits, permission mode, `setting_sources`, flag `settings`, appended system prompt, `env`, `strict_mcp_config`. |
| `checks.py kill --case long_sleep [--signal SIGTERM\|SIGKILL]` | Starts a case in its own process group, waits for the agent's Bash tool to run `sleep 120`, records the process tree and the binary's environment variable names, kills the group, reports survivors (and the container for `docker_then_sleep`). |
| `checks.py home --case NAME` | Lists files under `$HOME` created or changed by one run. |
| `checks.py fake_home --variant empty\|expired` | Runs `success` with `HOME` pointing at a temp folder with no login, or with a credential file holding FAKE expired tokens. The real login is never touched. |
| `checks.py auth_status` | Runs the bundled binary's `auth status --json` (no model call); prints key names and `loggedIn` only. |
| `in_flow.py --out DIR` | Starts a throwaway Prefect server (temp `PREFECT_HOME`, SQLite, 127.0.0.1, free port) and a `process` worker, deploys `flow/sdk_child_flow.py`, runs it once; the flow-run process starts `run_case.py --case success` as a child. Stops everything it started. Run it with torca's `.venv/bin/python`. |
| `concurrent.py --out DIR -n 10` | N one-turn sessions at the same moment on one login: results, timings, rate-limit events, token-refresh or auth errors, credential file before and after. |
| `instructions.py REPO` | Builds the `instructions_only` appended prompt from the repository's `CLAUDE.md` files (imports expanded, nested files labelled). |
| `scrub.py RAW FIXTURE` | Turns a raw `messages.jsonl` into a committable fixture; refuses if anything secret- or host-shaped is left. |
| `worker1.sh` | Checks 6 and 7 on another machine (Worker 1, under tmux). |

`flow/` is a folder of its own because the process worker starts the flow-run process with the
deployment's folder as working directory, and this folder's `concurrent.py` (the name the story asks
for) would shadow the standard library's `concurrent` package. For the same reason every script
here removes its own folder from `sys.path` before importing anything else.

## Commands used on Worker 2

```sh
P=spike/sdk/.venv/bin/python; O=spike/sdk/out/w2
$P spike/sdk/run_case.py --case success --out $O
$P spike/sdk/run_case.py --case max_turns --out $O --cwd "$(mktemp -d)"
$P spike/sdk/run_case.py --case budget --out $O --cwd "$(mktemp -d)"
ANTHROPIC_API_KEY=sk-ant-api03-FAKE... $P spike/sdk/run_case.py --case invalid_key --keep-api-key --out $O
$P spike/sdk/checks.py kill --case long_sleep --signal SIGTERM --out $O
$P spike/sdk/checks.py kill --case long_sleep --signal SIGKILL --out $O
$P spike/sdk/checks.py kill --case docker_then_sleep --out $O && docker rm -f torca-spike-f55
$P spike/sdk/run_case.py --case edit_and_test --permission-mode MODE --cwd REPO --out $O \
    --env ENABLE_CLAUDEAI_MCP_SERVERS=false
$P spike/sdk/run_case.py --case instructions --cwd REPO --out $O --append-system-prompt-file APPENDED \
    --env ENABLE_CLAUDEAI_MCP_SERVERS=false
systemd-run --user --unit torca-sdk-spike-5 --wait --collect --pipe -p WorkingDirectory=$PWD \
    $PWD/.venv/bin/python spike/sdk/in_flow.py --out $O/inflow --label "Worker 2 systemd user unit" </dev/null
$P spike/sdk/concurrent.py --out $O/concurrent -n 10 --label "Worker 2"
python3 spike/sdk/scrub.py $O/<run>/messages.jsonl tests/fixtures/runner_output/claude_agent/<name>.jsonl
```
