<p align="center"><img src="docs/assets/banner.png" alt="torca: tickets in, pull requests out. Tickets go to torca, free workers pull them and run Claude, and each result comes back as a pull request waiting for your review." width="100%"></p>

<p align="center">
  <a href="LICENSE"><img alt="License: Apache-2.0" src="https://img.shields.io/badge/license-Apache--2.0-0b6e8a"></a>
  <a href="https://github.com/torcahq/torca/actions/workflows/ci.yml"><img alt="CI" src="https://github.com/torcahq/torca/actions/workflows/ci.yml/badge.svg"></a>
  <img alt="Python 3.12 and 3.13" src="https://img.shields.io/badge/python-3.12%20%7C%203.13-06222e">
  <img alt="Status: early" src="https://img.shields.io/badge/status-early-ff2e7e">
</p>

# torca

**torca turns tickets into pull requests by running a coding agent on a pool of your own machines.**

> **Status: early, used by its author.** Release 1 (`v0.1.0`) is the first cut: expect rough edges and changes
> between releases, and read the [security limits](docs/operations.md#security-limits) first. The agent runs without
> a sandbox.

torca (Ticket ORChestrAtor) runs each ticket once, in a fresh checkout, within your quota: you write what you want, a
free machine does it with Claude, you review the result. Built on [Prefect 3](https://www.prefect.io/) and the
[Claude Agent SDK](https://github.com/anthropics/claude-agent-sdk-python).

## Install

You need [uv](https://docs.astral.sh/uv/) and git, and Linux (or WSL2). Install from a git tag:

```sh
# On the Bridge
uv tool install --python 3.12 'torca @ git+https://github.com/torcahq/torca@v0.1.0'

# On each worker
uv tool install --python 3.12 'torca[claude] @ git+https://github.com/torcahq/torca@v0.1.0'
```

`v0.1.0` is Release 1. `@main` already has Release 1.1 work in progress.

- [Operations](docs/operations.md): set up the Bridge, a Linux worker and a WSL2 worker; runbook and upgrades
- [Configuration](docs/configuration.md): every key
- [Git over SSH for torca repos](docs/repos-ssh.md): worker keys that can only fetch and push torca repos
- [Moving a project to torca repos](docs/repos-migration.md): step by step, from worker tokens to promote on the Bridge
- [Release checklist](docs/release-checklist.md)

## How it works

![One ticket's journey: you write a ticket, torca queues it, a free machine pulls it and runs Claude with your tests, and you review the pull request.](docs/assets/how-it-works.png)

- **Machines pull work; nobody pushes it.** Each machine runs a torca worker that asks for a job when it has room.
  You never name a host, a switched-off machine never blocks anything, and a job lost with a machine is retried on
  another one.
- **Tickets can wait for each other.** A ticket can depend on others (`--after`), so a chain runs in the right order.
- **Routing by machine tags.** A ticket that needs a GPU, a Mac or lots of RAM goes only to a machine that has it.
- **Quota is a pause, not a failure.** When a usage limit is hit, torca stops handing out work and resumes after the
  reset. Quota never marks a ticket as failed.
- **You stay the reviewer.** Every job runs in a fresh checkout with time and turn limits, then your tests and lint,
  and ends as a pull request. torca never merges and never pushes to your base branch.
- **No stored AI credentials.** Each machine uses the Claude login already on it. The agent's environment holds no
  forge or tracker tokens, but with no sandbox it can read files of the user it runs as
  ([security limits](docs/operations.md#security-limits)).

## A first look

After the [set-up](docs/operations.md):

```bash
# On the always-on machine (the torca Bridge), next to its own Prefect server
torca bridge run

# On each worker machine
torca worker join http://<private-address>:4210 --no-service --capability gpu --limit 2
torca worker run

# On the Bridge: add tickets one by one, or as JSON lines copied from the tracker you already use
torca ticket add "Add CSV export to the reports page" --repo api
torca ticket add "Document the CSV export" --repo api --after 1
my-tracker-export | torca ticket add --json -

# Watch
torca status
torca ticket show 1
```

`ticket add --json -` never adds the same ticket twice when it carries an `external_ref`, so a small script can keep
torca in step with GitHub, Linear, Jira or your own tracker.

## Names you will meet

| Name | What it is |
|---|---|
| **torca bridge** | The controller: the always-on machine that holds the queue and decides what runs next |
| **torca worker** | The program each worker machine runs; it asks the bridge for work |
| **torca tickets** | The built-in tracker (SQLite) and the run queue |
| **Watchkeeper** | The health checker on each worker (memory, disk, Claude login); it stops the machine taking work when something is wrong |

Generic terms keep their usual meaning: pool, worker, tracker, publisher, runner, gateway.

## Releases

| Release | Scope |
|---|---|
| **M0** | Spikes that check the Prefect 3 and Claude Agent SDK behaviour the design relies on |
| **Release 1** (`v0.1.0`, released 2026-12-16) | Claude through the Agent SDK; torca tickets as the queue, with dependencies and batch import; GitHub pull requests as results; routing by machine tags; quota pause and resume; health checks and clean-up on each worker; systemd, tmux or a Windows scheduled task (WSL2) |
| **Release 1.1** | torca repos (result branches kept on your own machines, then promoted to GitHub), `torca up` with an embedded Prefect server, remote CLI over SSH, `doctor`, backup, quota reserve, tiers and sizes that pick the model, story files, GitHub Issues as a tracker |
| **Release 2** (`v1.0.0`) | Other agents (any shell command, Codex, Gemini CLI, Aider, OpenHands), `torca mcp` for planning agents, a gateway for machines outside your network, budgets and fair share, sandboxing, more forges and trackers, PyPI |

## Built with the agents it runs

Each step of Release 1 is one pull request written by a Claude agent running headless on the maintainer's machines
and reviewed before it is merged. Once Release 1 runs real tickets, the rest of torca is built with torca.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) and the [Code of Conduct](CODE_OF_CONDUCT.md). Security reports:
[SECURITY.md](SECURITY.md).

## License

[Apache-2.0](LICENSE)
