<p align="center"><img src="https://raw.githubusercontent.com/torcahq/torca/main/docs/assets/banner.png" alt="torca: tickets in, pull requests out. Tickets go to torca, free workers pull them and run Claude, and each result comes back as a pull request waiting for your review." width="100%"></p>

<p align="center">
  <a href="https://github.com/torcahq/torca/blob/main/LICENSE"><img alt="License: AGPL-3.0" src="https://img.shields.io/badge/license-AGPL--3.0-0b6e8a"></a>
  <a href="https://github.com/torcahq/torca/actions/workflows/ci.yml"><img alt="CI" src="https://github.com/torcahq/torca/actions/workflows/ci.yml/badge.svg"></a>
  <img alt="Python 3.12 and 3.13" src="https://img.shields.io/badge/python-3.12%20%7C%203.13-06222e">
  <a href="https://pypi.org/project/torca-cli/"><img alt="Version on PyPI" src="https://img.shields.io/pypi/v/torca-cli?color=ff2e7e"></a>
</p>

# torca

**Put your computers on the night shift.** torca gives your tickets to AI coding agents on machines you already own, and
brings back pull requests, reports and reviews for you to read.

**Free and open source, forever:** download it, host it yourself, use it for anything. No account, no seat limit, no
ticket limit. torca even builds itself: its own tickets run on torca.

torca runs Claude Code on your own machines, using the account each machine is already signed in to. You write what you want as a ticket. A free machine runs the agent in a fresh checkout, your tests run, and the result
waits for your review as a pull request (or a written report). torca handles the queue, tickets that wait for each other, usage limits,
budgets and a fair share between pieces of work.

> **Before you start:** the agent runs without a sandbox unless you [turn one on](https://github.com/torcahq/torca/blob/main/docs/sandbox.md): read the
> [security limits](https://github.com/torcahq/torca/blob/main/docs/operations.md#security-limits) first.

## Install

You need [uv](https://docs.astral.sh/uv/), Python 3.12 or 3.13 and git. The Bridge runs on Linux (or WSL2); workers
run on Linux, WSL2 or macOS.

**From PyPI:** the package is `torca-cli` and the command is `torca`.

```sh
# On the Bridge (add the extras you use: gateway, mcp)
uv tool install --python 3.12 'torca-cli[gateway,mcp]'

# On each worker
uv tool install --python 3.12 'torca-cli[claude]'
```

**Offline, from a wheelhouse:** each GitHub release has a tarball per Linux architecture (x86_64, aarch64) and Python
version (3.12, 3.13). Unpack the one that matches the machine into an empty folder, then:

```sh
uv tool install --offline --find-links <folder> 'torca-cli[claude]'
```

uv and that Python must already be installed. The tarballs hold the `claude` extra only; for the `gateway` or `mcp`
extra, or for macOS, [build a wheelhouse](https://github.com/torcahq/torca/blob/main/docs/release-checklist.md#publishing) on a connected machine of the same
kind.

## torca webOS

[torca webOS](https://github.com/torcahq/torca-webos) is a web app that shows your tickets and runs, and it is
optional. It is free to host yourself, on the Bridge machine or another one. The Bridge itself needs Linux or WSL2; the
web app also runs on macOS. See [connecting a web app](https://github.com/torcahq/torca/blob/main/docs/cloud.md).

## Quickstart

- [One machine](https://github.com/torcahq/torca/blob/main/docs/operations.md#one-command-start): `torca up` starts everything locally.
- [A team](https://github.com/torcahq/torca/blob/main/docs/quickstart-team.md): several hosts, two projects, two agents, pull requests and
  budgets. The configuration is in [`examples/team`](https://github.com/torcahq/torca/blob/main/examples/team).

## Agents and forges

Runners other than Claude (Codex, Gemini, any command) are packages of this repository: see
[how to install them](https://github.com/torcahq/torca/blob/main/docs/runner-plugins.md).

| Agent | Runner `type` | Notes |
|---|---|---|
| Claude | `claude_agent` | the default; uses the account each machine is already signed in to, or an API key if you set one in `credentials` |
| [Codex CLI](https://github.com/torcahq/torca/blob/main/plugins/torca-runner-codex/docs/runner-codex.md) | `codex_cli` | not yet verified against a real run |
| [Gemini CLI](https://github.com/torcahq/torca/blob/main/plugins/torca-runner-gemini/docs/runner-gemini.md) | `gemini_cli` | not yet run against the real binary; needs a paid or Code Assist login |
| [Any command](https://github.com/torcahq/torca/blob/main/plugins/torca-runner-shell/docs/runners-shell.md) | `shell` | your own script, or a tool such as Aider or OpenHands started by a command |

| Forge | Publisher `type` | Notes |
|---|---|---|
| [GitHub](https://github.com/torcahq/torca/blob/main/docs/connect-github.md) | `github` | pull requests from a worker |
| [GitLab](https://github.com/torcahq/torca/blob/main/plugins/torca-forge-gitlab/docs/forge-gitlab.md) | `gitlab` | read-only forge for `promote_via` (merge requests) |
| [Gitea and Forgejo](https://github.com/torcahq/torca/blob/main/plugins/torca-forge-gitea/docs/forge-gitea.md) | `gitea` | read-only forge for `promote_via` |

## Documentation

- [Operations](https://github.com/torcahq/torca/blob/main/docs/operations.md): set up the Bridge, a Linux worker and a WSL2 worker; runbook and upgrades
- [Configuration](https://github.com/torcahq/torca/blob/main/docs/configuration.md): every key
- [CLI reference](https://github.com/torcahq/torca/blob/main/docs/cli.md): the options of `torca`, help and the version
- [A queue is one piece of work](https://github.com/torcahq/torca/blob/main/docs/feature-queues.md): queues and groups, with a feature over two repositories as the example
- [Ticket queues](https://github.com/torcahq/torca/blob/main/docs/ticket-queues.md): named lines of ready tickets that people make, name and change
- [Report and review tickets](https://github.com/torcahq/torca/blob/main/docs/reports.md): tickets that deliver a written answer, and what "pushes nothing" means
- [Upgrading](https://github.com/torcahq/torca/blob/main/docs/upgrade.md), with where removed features went: [torca repos](https://github.com/torcahq/torca/blob/main/docs/removed-repos.md),
  [the merge gate](https://github.com/torcahq/torca/blob/main/docs/removed-gate.md)
- [Release checklist](https://github.com/torcahq/torca/blob/main/docs/release-checklist.md)

## How it works

![One ticket's journey: you write a ticket, torca queues it, a free machine pulls it and runs Claude with your tests, and you review the pull request.](https://raw.githubusercontent.com/torcahq/torca/main/docs/assets/how-it-works.png)

- **Machines pull work; nobody pushes it.** Each machine runs a torca worker that asks for a job when it has room.
  You never name a host, a switched-off machine never blocks anything, and a job lost with a machine is retried on
  another one.
- **Tickets can wait for each other.** A ticket can depend on others (`--after`), so a chain runs in the right order.
- **Routing by machine tags.** A ticket that needs a GPU, a Mac or lots of RAM goes only to a machine that has it.
- **Quota is a pause, not a failure.** When a usage limit is hit, torca stops handing out work and resumes after the
  reset. Quota never marks a ticket as failed.
- **You stay the reviewer.** Every job runs in a fresh checkout with time and turn limits, then your tests and lint,
  and ends as a pull request (a [report or review ticket](https://github.com/torcahq/torca/blob/main/docs/reports.md) ends as a written answer and pushes nothing). torca never merges or pushes to your base branch ([where the merge gate went](https://github.com/torcahq/torca/blob/main/docs/removed-gate.md)).
- **No stored AI credentials.** Each machine uses the account already signed in on it.
  The agent's environment holds no forge or tracker tokens, but with no sandbox it can read files of the user it runs as
  ([security limits](https://github.com/torcahq/torca/blob/main/docs/operations.md#security-limits)).

## A first look

After the [set-up](https://github.com/torcahq/torca/blob/main/docs/operations.md), on a private network without the gateway:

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
| **Watchkeeper** | The health checker on each worker (memory, disk, the agent's access); it stops the machine taking work when something is wrong |

Generic terms keep their usual meaning: pool, worker, tracker, publisher, runner, gateway.

## Releases

| Release | Scope |
|---|---|
| **M0** | Spikes that check the Prefect 3 and Claude Agent SDK behaviour the design relies on |
| **Release 1** (`v0.1.0`, released 2026-12-16) | Claude through the Agent SDK; torca tickets as the queue, with dependencies and batch import; GitHub pull requests as results; routing by machine tags; quota pause and resume; health checks and clean-up on each worker; systemd, tmux or a Windows scheduled task (WSL2) |
| **Release 1.1** | torca repos (result branches kept on your own machines, then promoted to GitHub), `torca up` with an embedded Prefect server, remote CLI over SSH, `doctor`, backup, quota reserve, story files, GitHub Issues as a tracker |
| **Release 2** (`v1.0.0`) | Other agents (any shell command, Codex, Gemini CLI), `torca mcp` for planning agents, a gateway for machines outside your network, budgets and fair share, sandboxing, more forges and trackers, PyPI |

## Built with the agents it runs

Release 1 was built step by step, one reviewed pull request each, by Claude agents running headless on the maintainer's
machines. Since then torca's own tickets run on torca.

torca runs its jobs on [Prefect 3](https://www.prefect.io/), and Claude through the
[Claude Agent SDK](https://github.com/anthropics/claude-agent-sdk-python).

## Contributing

See [CONTRIBUTING.md](https://github.com/torcahq/torca/blob/main/CONTRIBUTING.md) and the [Code of Conduct](https://github.com/torcahq/torca/blob/main/CODE_OF_CONDUCT.md). Security reports:
[SECURITY.md](https://github.com/torcahq/torca/blob/main/SECURITY.md).

## License

[AGPL-3.0](https://github.com/torcahq/torca/blob/main/LICENSE) (GNU Affero General Public License, version 3): free to use, change and host yourself, forever. If you
pass torca on, or let others use your changed version over a network, you must offer them its source code under the
same license. 1.12.0 and earlier versions were released under Apache-2.0 and stay available under it.

### Using torca at work?

Companies can use torca for free under the same license, and you do not need to ask. We would love to hear from you,
though: [hello@torcahq.com](mailto:hello@torcahq.com).

If the AGPL does not fit your company, or you want to build torca into a product or service of your own without sharing
your source, write to us for a separate written license. Write to us for support or a custom feature too.

The license does not cover the names. Please do not use "torca", "torca webOS" or "torca HQ", or the logos, for your own
product or hosted service without our written permission.
