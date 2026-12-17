# The `codex_cli` runner

Runs a job with the [Codex CLI](https://github.com/openai/codex) headless. Provider: `openai`.

The class sets `PLUGIN_NAME = "codex_cli"`, so `type = "codex_cli"` can be used once torca discovers runner
plug-ins. Until then it is not selectable.

## Setup

Install the Codex CLI on the worker so that `codex` is on `PATH`, and run `codex login` as the service user. torca
stores no credentials.

```toml
[runners.codex]
type = "codex_cli"
credentials = "host_login"   # or "env:NAME" / "file:PATH" for an API key
```

With an API key reference, the key is passed to Codex as `OPENAI_API_KEY` and `CODEX_API_KEY`, and it is redacted
from logs. A worker job does not yet read this table, so jobs use `host_login`.

## What runs

```sh
codex exec --json --sandbox workspace-write -c 'approval_policy="never"' --skip-git-repo-check [--model MODEL] -
```

The prompt goes to stdin; `repo_settings` adds the flags below. Job turn and budget limits are not enforced; the
time limit is.

## `repo_settings`

| Value | `CODEX_HOME` | Project `.codex/` | `AGENTS.md` | Extra flags |
|---|---|---|---|---|
| `ignore` | per job | off (project untrusted) | off | `--ignore-rules`, `-c project_doc_max_bytes=0` |
| `instructions_only` | per job | off (project untrusted) | read | `--ignore-rules` |
| `allow` | the user's (`~/.codex`) | as the user's config says | read | none |

The per-job home holds no user config. For a host login its `auth.json` is a link to the user's file, so a refreshed
token is written there and the login is never copied.

## Outcomes and quota

A finished turn is `success`; a declined command is `task_failed`. A usage limit is `quota_exhausted`, a rejected
login `auth_expired`, and a run without a final turn event `infra_failure`. Usage window numbers come from the
session's rollout file, because `codex exec --json` does not print them.

## Not yet verified

The tested version is set to `0.178.0`, but no real run has been captured. The fixtures are written by hand from the
Codex sources and documentation. Check these against a capture:

- the event and item names, and that a usage limit or rejected login arrives as `turn.failed`;
- the message texts used to classify failures and to read the reset time;
- the rollout path (`sessions/**/rollout-*<thread id>.jsonl`) and its `rate_limits` fields;
- the flags `--sandbox`, `--model`, `--ignore-rules` and the `-c` keys;
- that an untrusted project skips `.codex/` and still reads `AGENTS.md`, and that `project_doc_max_bytes=0` turns
  `AGENTS.md` off;
- that Codex writes refreshed tokens through the `auth.json` link and does not replace it;
- which of `CODEX_API_KEY` and `OPENAI_API_KEY` `codex exec` reads;
- that a sandbox refusal shows as a `declined` command. A command that only fails inside the sandbox is not
  detected.
