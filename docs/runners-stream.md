# Writing a stream runner

A *stream runner* runs an agent that torca starts as its own child process and that reports what it
does in JSON files: Claude through the Agent SDK, and Codex and Gemini as [plug-in packages](runner-plugins.md). The generic part
lives in `torca.runners.stream.StreamRunner`; a new runner is one subclass, a mapping table and a
set of recorded fixtures. `torca.runners.claude_agent` is the worked example; `plugins/torca-runner-codex` is another.

## What the base does

`StreamRunner.run(req, ctx)`:

1. calls the hooks `stdin(req)`, `env(req)` and `argv(req)`, in that order. A hook that raises
   `SetupFailed(result)` ends the run with `result` before anything starts (invalid options, a
   missing API key);
2. deletes stale `RESULT_FILE`, `PROGRESS_FILE` and `EVENTS_FILE` from `req.log_dir`;
3. starts the child through `ctx.process` in its own process group, with exactly `env`, in
   `req.workspace`, with `req.limits.timeout_s` as the time limit and its redacted output in
   `agent.log`. It emits `agent_started` with the group id and keeps it in `last_pgid`;
4. while the child runs, forwards `PROGRESS_FILE` through `ctx.emit` (see below) and, once
   `ctx.cancel_requested()` is true, sends `SIGTERM` to the whole group, then `SIGKILL` after 10 s;
5. when the child has ended, reads `RESULT_FILE` into `evidence_model` (`None` if it is missing,
   broken or does not fit the model) and returns `map_events(evidence, end)`. `end` is a `StreamEnd`: `timed_out`,
   `timeout_s`, `cancelled`, `exit_code`, `signal` and `stderr_tail`.

A child that cannot be started gives `INFRA_FAILURE` with `error_kind="spawn_failed"`.

## What a subclass provides

| Member | What it is |
|---|---|
| `provider` | the quota account family: `anthropic`, `openai`, `google` (R28 (4)) |
| `TESTED_VERSIONS` | a `packaging` specifier of the agent versions tested, for example `">=0.40,<0.50"` |
| `evidence_model` | the Pydantic model of `RESULT_FILE`, a subclass of `StreamEvidence`; the child writes it, `run` reads it |
| `RESULT_FILE`, `PROGRESS_FILE`, `EVENTS_FILE` | file names in `req.log_dir` (defaults `result.json`, `progress.jsonl`, `events.jsonl`) |
| `argv(req)` | the child's command line |
| `env(req)` | the child's whole environment; build it with `scrub_env` from the `CredentialPlan` |
| `stdin(req)` | optional: bytes the child reads (default nothing) |
| `map_events(evidence, end)` | the mapping table: the evidence model (or `None`) and `StreamEnd` to a `RunnerResult` |
| `probe()`, `credentials()` | as for every runner (`torca.plugins.Runner`) |

`version_warning(version)` returns a soft warning when `version` lies outside `TESTED_VERSIONS`
(`None` inside it, or when the range is empty). `probe` adds it to its `detail`; it never makes the
runner unavailable.

## The argv and the child

Either the agent's own binary writes the files, or a small torca-owned wrapper (like
`claude_agent/child.py`) reads the agent's event stream and writes them. Either way the child:

- appends the raw events, one JSON object per line, to `EVENTS_FILE` (kept for debugging);
- appends progress lines to `PROGRESS_FILE`: `{"kind": "progress", ...}` once per turn and
  `{"kind": "quota.warning", ...}` when a quota window is nearly used. Progress is throttled to one
  line per `progress_interval_s` (5 s); quota warnings are sent at once;
- writes `RESULT_FILE` once, at the end, with everything the mapping needs: the final result event,
  the last rate-limit or quota windows seen, the agent's version, an error it reported. It writes
  the runner's `evidence_model`, so writer and reader share one type: a field renamed on one side is
  a type error, not a silent `None`. Unknown fields are ignored and missing ones get their defaults,
  so a file of a neighbouring version still reads; a file that does not fit is no evidence (the
  no-result rule). Give a field that does not decide the outcome (tokens, cost, usage windows, texts)
  the type `Side[...]`: an odd value there is dropped alone and never costs a finished run its result.

## The mapping table

`map_events` turns evidence into exactly one outcome. Write it as a table in the module docstring
first (event or field, outcome, `error_kind`), then as code. The rows every runner needs:

| Evidence | Outcome |
|---|---|
| `end.timed_out` | `TIMEOUT` |
| `end.cancelled` | `CANCELLED` |
| login rejected (401, 403, the agent's auth error) | `AUTH_EXPIRED` |
| usage limit, rate limit, billing | `QUOTA_EXHAUSTED` with a `QuotaSignal` |
| server error, overloaded | `INFRA_FAILURE` |
| no result event | `INFRA_FAILURE`, `error_kind="no_result"` (the *no-result rule*) |
| turn or budget limit, refusal, error result | `TASK_FAILED` |
| a clean result | `SUCCESS` |

`torca.runners.stream.no_result(end, **common)` implements the first two rows and the no-result
rule, with the exit code or signal and the last line of stderr in `detail`. Call it when
`evidence` is `None`, unless the agent can leave useful evidence without a result (as
`claude_agent` does, where an auth error may come before any result).

Always fill `usage`, `runner_version` and `windows` when the evidence has them, whatever the
outcome.

## Fixtures per outcome

Record one real stream per outcome with the agent's tested version, scrub it (no tokens, account
ids, host names or paths) and keep it under `tests/fixtures/runner_output/<runner>/`, one file per
outcome: `success`, `max_turns`, `auth_expired`, `rate_limit`, `permission_denied` and so on. The
runner's tests replay each file and assert the outcome, `error_kind`, usage and windows. When the
agent's format changes, record again and update `TESTED_VERSIONS`.

## A stub binary

The base's own tests (`tests/unit/runners/test_stream.py`) use a stub child,
`tests/fixtures/runner_output/stream/stub_agent.py`: a Python script that replays a fixture of
steps (`progress`, `quota_warning`, `result`, `sleep`, `stderr`, `spawn`, `hang`, `exit`) into the
files. A new runner can test its argv and env the same way: point `argv` at a stub that records its
arguments and environment and replays a recorded stream, so no agent and no network are needed.
