# Claude Agent SDK notes (spike M0-E2-S4, V12)

What the Claude Agent SDK does on a real worker that is logged in to Claude with a subscription,
measured for the `claude_agent` runner. Scripts: [`spike/sdk/`](../spike/sdk/README.md). Recorded
message streams: `tests/fixtures/runner_output/claude_agent/*.jsonl` (scrubbed).

- **Tested version:** `claude-agent-sdk==0.2.195` (bundles Claude Code 2.1.348), Python 3.12,
  2026-12-16. Model for every check: the `haiku` alias (resolved to `claude-haiku-5-5`), which was
  enough for the tool-using checks too.
- **Machines:** Worker 2 (Linux x86_64, subscription login in `~/.claude/.credentials.json`,
  `ANTHROPIC_API_KEY` unset). Worker 1 (WSL2, kernel 6.6 `microsoft-standard-WSL2`) ran checks 6 and 7
  afterwards with `spike/sdk/worker1.sh` under tmux (SDK 0.2.195).
- **Shared login:** the Claude Code session that ran this spike, and another spike job on the same
  machine, used the same login at the same time. The numbers below include that load.
- **Cost:** the SDK's own estimate for every run in this spike together was below $0.20
  (one-turn Haiku runs cost about $0.0012 each; the first run of a cwd about $0.0035 for the cache
  write).

Verdict words: **confirmed** (as SPEC §5.2 / §8.9 assume), **differs: …** (works, but not as
written; the difference is given), **not reachable** (could not be observed without waste).

## Outcome mapping, as observed (replaces the field names in SPEC §5.2)

Raw CLI message `type` → SDK class: `system` → `SystemMessage` (subtypes `init`,
`commands_changed`, …), `assistant` → `AssistantMessage`, `user` → `UserMessage` (tool results),
`rate_limit_event` → `RateLimitEvent`, `result` → `ResultMessage`.

| Evidence (SDK fields) | Seen in | Outcome |
|---|---|---|
| `ResultMessage.subtype == "success"`, `is_error == False`, `permission_denials == []` | `success.jsonl`, `tools_bypass.jsonl` | `success`; usage from `total_cost_usd`, `usage`, `num_turns`, `model_usage`; `session_ref = session_id` |
| `subtype == "success"`, `is_error == False`, `permission_denials` not empty | `permission_denied.jsonl` | the agent was blocked by a would-be prompt; treat as `task_failed`, `error_kind = "permission_denied"`. Under `bypassPermissions` nothing prompts: a refusal then comes from a deny rule or a hook (the repository's own guard), the agent went on, and the result is `success` with the refusals named in `detail` |
| `subtype == "error_max_turns"`, `is_error`, `terminal_reason == "max_turns"`, `errors == ["Reached maximum number of turns (1)"]` | `max_turns.jsonl` | `task_failed`, `error_kind = "error_max_turns"` |
| `subtype == "error_max_budget_usd"`, `is_error`, `terminal_reason == "budget_exhausted"` | `budget_stop*.jsonl` | `task_failed`, `error_kind = "error_max_budget_usd"` |
| `AssistantMessage.error == "authentication_failed"`, then `ResultMessage` with `subtype == "success"`, `is_error == True`, `terminal_reason == "api_error"`; `api_error_status == 401` for an API key, `None` for a subscription login | `invalid_key.jsonl`, `not_logged_in.jsonl`, `auth_expired.jsonl` | `auth_expired`. The text tells the cases apart: `Invalid API key · Fix external API key`, `Not logged in · Please run /login`, `Failed to authenticate: OAuth session expired and could not be refreshed` |
| `AssistantMessage.error` in `rate_limit` / `billing_error` / `server_error`, `RateLimitEvent.rate_limit_info.status == "rejected"` | not observed (see check 1) | as SPEC §5.2; names taken from the SDK's `AssistantMessageError` and `RateLimitStatus` literals |
| `ResultMessage.api_error_status` (429, 5xx, 529) with `is_error` and `subtype == "success"` | documented by the SDK, not observed | `quota_exhausted` (429) or `infra_failure` (5xx, 529) |

Two things the runner child must handle that SPEC §5.2 does not mention:

1. **`query()` raises after an error result.** For every result with `is_error == True` (max turns,
   budget, auth), the SDK first yields the `ResultMessage` and then raises
   `claude_agent_sdk._errors.ResultError` ("Claude Code returned an error result: … (exit code: 1)").
   The child must keep the last `ResultMessage` and treat this exception as expected, not as
   `infra_failure`.
2. **Auth errors arrive as `subtype == "success"` with `is_error == True`.** Map on
   `AssistantMessage.error` first, then on `is_error`, never on `subtype` alone.

The result also carries `credential_expires_at` (ISO time when the login itself expires, about
24 days ahead here; not the access token's expiry), `terminal_reason`, `permission_denials`
(`tool_name`, `tool_use_id`, `tool_input`) and `api_error_status`.

## Checks

### Check 1: base V12

| Item | Verdict | Evidence |
|---|---|---|
| success (tiny task) | confirmed | `subtype "success"`, 1 turn, ~1.2 s, `apiKeySource "none"` in `init` |
| `max_turns=1` stop | confirmed | `error_max_turns` after one tool call |
| `max_budget_usd` tiny stop | confirmed | `error_max_budget_usd`; see check 4 |
| invalid API key | differs | `AssistantMessage.error "authentication_failed"`, result `subtype "success"` + `is_error`, `api_error_status 401`; then `ResultError` raised |
| rate-limit rejection | not reachable | only `status "allowed"` events appeared; the limit was not pushed on purpose |
| message and field names | differs | table above; `RateLimitInfo.utilization` stays `None`, the numbers are only in `raw` (check 3) |
| existing login with real `HOME`, no API key | confirmed | `init.apiKeySource == "none"`, runs bill the subscription; nothing copied |
| process-group kill | differs | SIGTERM to the group: the binary and the Bash tool's processes are gone within 3 s. **SIGKILL to the group leaves the Bash tool's command running**: the binary starts every Bash command with `setsid` (own session and process group), and it reparents to PID 1 |
| wheels linux x86_64 and arm64 | confirmed | PyPI 0.2.195: `manylinux_2_17_x86_64`, `manylinux_2_17_aarch64` (also macOS arm64/x86_64, win_amd64); `requires_python >= 3.10` |
| `env` inheritance | confirmed | the binary and the Bash tool see the parent's variables plus `ClaudeAgentOptions.env`; the SDK drops only `CLAUDECODE` and adds `CLAUDE_CODE_ENTRYPOINT`, `CLAUDE_AGENT_SDK_VERSION`. Prefect's `PREFECT_*` variables reach the agent unless the child removes them |
| `setting_sources=[]` ignores a repo hook | confirmed | a `.claude/settings.json` with `SessionStart`, `UserPromptSubmit` and `PreToolUse` hooks and an `.mcp.json` server: no marker file was written |

Also found: **`setting_sources=[]` does not stop the account's claude.ai connectors.** With a
subscription login, every session connected the connectors set up on the account at claude.ai
(mail, calendar, drive, chat and others) and the agent could list them as tools. Setting
`ENABLE_CLAUDEAI_MCP_SERVERS=false` in the child's environment removes them (no MCP log, no tools).
The child should always set it.

**Verdict:** differs: everything works on the subscription login, but `query()` raises
`ResultError` after error results, auth errors have `subtype "success"`, SIGKILL alone orphans Bash
tool processes (send SIGTERM first and wait ≥ 5 s, or kill the whole cgroup/session), and account
connectors load unless `ENABLE_CLAUDEAI_MCP_SERVERS=false`.

### Check 2: (a) permission mode for headless edits and tests

Task: fix a one-line bug in a temp git repo and run `python3 -m unittest`.

| `permission_mode` | Edit | Bash (`python3 -m unittest`) | Result |
|---|---|---|---|
| `default` | denied | denied | not fixed |
| `acceptEdits` | allowed | denied | fixed, tests not run |
| `dontAsk` | denied | denied | not fixed |
| `auto` | allowed | allowed | fixed, tests pass |
| `bypassPermissions` | allowed | allowed | fixed, tests pass |

A would-be prompt never waits: the tool call is refused at once with a tool result
`is_error: true` ("This command requires approval", "Claude requested permissions to write to …,
but you haven't granted it yet", or "denied because Claude Code is running in don't ask mode"),
the model carries on, and the call is listed in `ResultMessage.permission_denials`. The run still
ends `subtype "success"`, `is_error False`.

**Verdict:** confirmed: `bypassPermissions` (and `auto`) edit and run tests with no prompt; a
would-be prompt is a refusal recorded in `permission_denials`, never a hang.

### Check 3: (c) utilisation and resets per window; (d) writes into the real home

(c) Every session emitted one `rate_limit_event` right after `init`:

```json
{"type": "rate_limit_event", "rate_limit_info": {"status": "allowed", "resetsAt": 1798002000,
 "rateLimitType": "seven_day", "overageStatus": "rejected", "isUsingOverage": false,
 "unifiedWindows": {"seven_day": {"utilization": 0.02, "resetsAt": 1798002000, "status": "allowed"}},
 "usageScopes": {"others": {"scope-1": {"utilization": 0.02, "resets_at": 1798002000, "at_limit": false}}}}}
```

Only the `seven_day` window was reported (no `five_hour` entry at this low use). The SDK's typed
`RateLimitInfo.utilization` is `None`; the per-window numbers are in
`rate_limit_info.raw["unifiedWindows"][<window>]["utilization" | "resetsAt" | "status"]` (Unix
seconds). `resets_at` is filled on the typed object.

(d) With `setting_sources=[]` and the real `HOME`, one run wrote:
`~/.claude/projects/<cwd-slug>/<session>.jsonl` (full transcript), `~/.claude.json` (updated),
`~/.claude/plugins/store/*.json`, `~/.claude/shell-snapshots/snapshot-bash-*.sh` (when Bash is used),
`~/.claude/backups/` and `~/.claude/sessions/`, and `~/.cache/claude-cli-nodejs/<cwd-slug>/mcp-logs-*`
(only while account connectors are on). `~/.claude/.credentials.json` did not change.

**Verdict:** differs: utilisation and reset time are reported per window below the limit, but only
in `raw.unifiedWindows` (the typed `utilization` is empty) and only for the windows the server
sends (`seven_day` here); each run leaves a transcript under `~/.claude/projects/`, so the
Watchkeeper should prune `~/.claude/projects/-*torca*` folders with the job's workspace.

### Check 4: (e) `max_budget_usd` under a subscription login (F18)

With `apiKeySource "none"` (subscription) and `max_budget_usd=0.000001`, both a plain prompt and a
tool-using prompt ended with `subtype "error_max_budget_usd"`, `terminal_reason
"budget_exhausted"`, `total_cost_usd` about $0.0012. The check runs after each API call on the
CLI's own price estimate, so a run overshoots by at most one call.

**Verdict:** confirmed: `max_budget_usd` is enforced under a subscription login (client-side
estimate at list prices, checked after each call).

### Check 5: (f) expired or revoked login; offline check; F17

Simulated with `HOME` pointing at a temp folder (the real login was never touched):

- **No login:** `AssistantMessage.error "authentication_failed"`, text `Not logged in · Please run
  /login`, `api_error_status None`, cost 0, about 0.2 s.
- **Expired access token and revoked refresh token** (a credential file with FAKE tokens and an old
  `expiresAt`): the binary tried a refresh, failed, and then surfaced as
  `authentication_failed` with text `Failed to authenticate: OAuth session expired and could not be
  refreshed`. It also **rewrote the credential file with empty tokens** (`accessToken ""`,
  `refreshToken ""`, `expiresAt 0`).
- **Offline check:** `claude auth status --json` (bundled binary, no network, 0.06 s) reports
  `loggedIn: true` for an expired but not yet refreshed token, so it cannot detect expiry by
  itself. After a failed refresh it reports `loggedIn: false`. Reading the credential file is as
  cheap: `claudeAiOauth.accessToken == ""` or `expiresAt == 0` means logged out.

F17: the credential file is `~/.claude/.credentials.json` (mode 0600), a JSON object with
`claudeAiOauth` (`accessToken`, `refreshToken`, `expiresAt` in ms, `refreshTokenExpiresAt`,
`scopes`, `subscriptionType`, `rateLimitTier`, `accountUuid`, `organizationUuid`, …) and `mcpOAuth`
(tokens of MCP connectors). During the spike (~20 minutes, ~60 sessions) no refresh happened: mtime
and sha256 stayed the same (the access token lives about 8 hours). The file is rewritten by: a
token refresh (by any Claude process of that user, including an interactive session), a failed
refresh (tokens blanked), a re-login, and MCP connector logins (`mcpOAuth`). **Owner test still
needed:** log out and back in on one worker (as the service user) and record whether
`claudeAiOauth.refreshToken` and `accountUuid` change; `spike/sdk/checks.py auth_status` prints the
shape and `run_case.py` the file's hash.

**Verdict:** differs: an expired or revoked login surfaces as `authentication_failed` (no 401 code
under a subscription), and a failed refresh blanks the tokens in the file, which is a cheap offline
"logged out" check; `auth status` alone cannot see expiry. The file changes on re-login but also on
routine refreshes and connector logins.

### Check 6: F5-1, SDK child from inside a Prefect flow-run process

Worker 2: `in_flow.py` under a systemd user unit (linger on, no TTY):

```sh
systemd-run --user --unit torca-sdk-spike-5 --wait --collect --pipe -p WorkingDirectory=$PWD \
    $PWD/.venv/bin/python spike/sdk/in_flow.py --out spike/sdk/out/w2/inflow \
    --label "Worker 2 systemd user unit" </dev/null
```

Prefect 3.9.8 server on 127.0.0.1 (free port, temp SQLite home), ready in 5.5 s; a `process`
worker ran the flow; the flow-run process (own session: `sid == pid`, no stdin TTY, no controlling
terminal, `INVOCATION_ID` set, real `HOME`) started `run_case.py --case success`: login found
(`apiKeySource "none"`), `subtype "success"` in 1.5 s; flow run `COMPLETED` in 5.8 s. The flow-run
environment holds 20 `PREFECT_*` variables (API URL, flow-run id, …); the child dropped them.
`worker1.sh` was also run on Worker 2 inside tmux: same result.

Note for M1: the process worker starts the flow-run process with the deployment's folder as
working directory, first on `sys.path`; a file there named like a stdlib module (`concurrent.py`)
breaks the flow run (`Crashed`).

**Verdict:** confirmed on Worker 2 (systemd user unit, linger, no TTY): login found, run completes.
**Verdict:** confirmed on Worker 1 (WSL2, tmux, flow-run child with no controlling TTY and
`stdin` not a TTY, `HOME` matches the password entry): login found, flow run `COMPLETED` in 5.8 s
(server ready 6.0 s), SDK child `success`. The credential file was rewritten by a routine token
refresh during this run, and the session still succeeded. Note: WSL stops the distro about 17 s
after the last `wsl.exe` client exits, and tmux alone does not keep it running. A worker on WSL2
needs something that keeps a `wsl.exe` client attached (see the worker install notes).

### Check 7: F5-2, 10 concurrent sessions on one login

Worker 2, `concurrent.py -n 10` (one-turn Haiku task each), while this spike's own Claude Code
session and another spike job used the same login:

| Measure | Value |
|---|---|
| sessions completed | 10 of 10, all `success` |
| wall time for the batch | 2.5 s |
| per-session time | 1.27–1.82 s; first message after ~0.15 s |
| token-refresh or auth errors | none (credential file unchanged) |
| rate-limit events | one per session, `status "allowed"`, `seven_day` utilisation 0.02 |
| estimated cost | $0.012 for the batch |

A second batch through `worker1.sh` (Worker 2, under tmux) gave the same picture (2.5 s, 10/10).

**Verdict:** confirmed on Worker 2: 10 concurrent sessions on one login all complete, no refresh
errors, only `allowed` rate-limit events.
**Verdict:** confirmed on Worker 1: 10 concurrent haiku sessions on one login, wall time 2.9 s
(per session 1.3–2.5 s, first message after about 0.25 s), all `success`, only `allowed`
rate-limit events (`seven_day`), no refresh errors, credential file unchanged.

### Check 8: F5-3 (F9), `repo_settings = "instructions_only"`

Test repository: `CLAUDE.md` ("end every reply with PINEAPPLE", plus `@extra.md` → "put MANGO in
every reply"), `sub/CLAUDE.md` ("replies using this folder include KIWI"), `sub/notes.txt`,
`.claude/settings.json` with three hooks and `enableAllProjectMcpServers`, `.mcp.json` with a
command server. Task: read `sub/notes.txt` and answer.

| Options | Root | `@` import | Nested | Hooks | Project MCP | Repo `apiKeyHelper` |
|---|---|---|---|---|---|---|
| A: `setting_sources=[]` | no | no | no | no | no | not run |
| B: `setting_sources=["project"]` | yes | yes | yes | **ran** | **ran** | (not tested) |
| C: B + `settings='{"disableAllHooks": true, "enableAllProjectMcpServers": false}'` + `strict_mcp_config=True` | yes | yes | yes | no | no | **ran** (and replaced the login) |
| D: A + root `CLAUDE.md` text appended to the system prompt (SPEC §5.2 as written) | yes | no | no | no | no | not run |
| E: A + torca-built text appended (all `CLAUDE.md` files, imports expanded, nested ones labelled) | yes | yes | yes | no | no | not run |

C shows that loading the `project` source is not safe even with hooks off: the repository's
`settings.json` can still run a command (`apiKeyHelper` ran; other helper keys were not tested)
and can set `env` for the agent (for example a base URL).

E is what `spike/sdk/instructions.py` builds: every `CLAUDE.md` outside `.git`, root first, each
under a heading saying which folder it applies to, `@path` lines replaced by the file's content
(relative to the importing file, at most 5 levels, never outside the repository).

**Verdict:** differs: SPEC §5.2's "`[]` plus the root `CLAUDE.md` appended" applies the root file
but not `@` imports or nested files; option E applies all three with no hooks, no MCP and no repo
commands, and is the recommended mapping.

### Check 9: F5-4, `docker`, `bun`, `git push` with no prompt

Under `bypassPermissions` and under `auto`, the Bash tool ran with no prompt and no denial:
`docker run --rm --name torca-spike-d9-… busybox echo hello-from-docker` (exit 0),
`git push origin HEAD:refs/heads/spike-d9` to a local bare repository (exit 0, branch created),
`git clone <bare> <dir>` (exit 0; the old "`git clone` requires approval" stop did not appear).
`bun --version`: exit 127, bun is not installed on Worker 2 (it was not installed for the spike).

**Verdict:** confirmed for `docker`, `git push` and `git clone` under `bypassPermissions` (and
`auto`); bun not installed on Worker 2, so `bun` could not be run (the permission layer did not
block the call: it reached the shell and got exit 127).

### Check 10: F5-5, cancel and containers

The agent started `docker run -d --name torca-spike-f55 busybox sleep 600`, then `sleep 120`; the
runner's process group got SIGTERM. The binary, the Bash tool and `sleep` were gone within 3 s;
the container was still `Up` afterwards (it belongs to the Docker daemon). Removed by hand.

**Verdict:** confirmed: killing the process group does not stop containers the agent started; the
`after_job` hook (M1-E4-S2) must remove them (for example by a `torca-<job>` name prefix or label
the prompt asks for).

## Closing answers

- **Recommendation:** build `claude_agent` on the Agent SDK as planned (do not switch to
  `claude_cli`): it uses the worker's existing subscription login with the real `HOME`, runs
  headless under systemd and inside a Prefect flow run, reports typed results, budgets and
  per-window usage, and needs only four changes to SPEC §5.2: catch `ResultError` after error
  results, map auth on `AssistantMessage.error`, kill with SIGTERM before SIGKILL (Bash commands run
  in their own session), and set `ENABLE_CLAUDEAI_MCP_SERVERS=false` in the child.
- **Permission mode:** `bypassPermissions`. It is deterministic and needs no classifier call
  (`auto` also passed every check but decides per call with a model and can refuse); jobs run in a
  disposable checkout as a dedicated service user. Still read `permission_denials`: in any
  other mode a non-empty list is `task_failed`; in this one it only names what a deny rule or a
  hook refused.
- **instructions_only options:** `setting_sources=[]`, `strict_mcp_config=True`,
  `env={"ENABLE_CLAUDEAI_MCP_SERVERS": "false"}`, and `system_prompt={"type": "preset", "preset":
  "claude_code", "append": <all CLAUDE.md files of the checkout, @ imports expanded, nested files
  labelled with their folder>}` (option E). Never `setting_sources=["project"]`: it runs the
  repository's `apiKeyHelper` even with `disableAllHooks`.
- **F17 answer:** `~/.claude/.credentials.json` changes on re-login (new tokens), but also on every
  token refresh (about every 8 hours, by any Claude process of that user), on a failed refresh
  (tokens blanked) and on MCP connector logins, so "the file changed" alone must not clear the
  sticky auth flag. M1-E4-S4 may clear it when the file changed **and** `claudeAiOauth.accessToken`
  is non-empty with `expiresAt` in the future; otherwise only `torca worker check --probe` clears
  it. An owner-run re-login test should confirm which fields change.
- **V12 (e) answer:** yes, `max_budget_usd` is enforced under a subscription login (as a
  client-side estimate at list prices, checked after each API call, so it can overshoot by one
  call). So `enforce_budget` does not need to be off under a subscription: M1-E1-S2 can default it
  to on for both login kinds (under a subscription the cap limits quota use, not money).
