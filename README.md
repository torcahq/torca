# torca

**Ticket orchestration for AI coding agents.** torca turns tickets into branches or pull requests by running a coding
agent of your choice on your own machines: once per ticket, in a clean checkout, within quota and budget. Built on
[Prefect](https://www.prefect.io/)## What it does

```
tickets (torca tickets, or GitHub Issues) ──► torca bridge (controller) ──► job queue ──► workers on your machines
        ▲                                                                                     │
        └──── status, summary, result branch or pull request ◄──── report ◄───────────────────┘
```

- **Works with nothing else installed.** `torca up` starts everything on one machine (including an embedded Prefect
  server); `torca ticket add "Fix the login bug" --repo ~/code/myapp` queues work; the result comes back as a branch
  for you to review. GitHub Issues and pull requests are an opt-in (`torca connect github`).
- **Pull-based pool.** Another machine joins with `torca worker join <bridge-url>`. Workers only make outgoing
  connections, so no VPN is required. Each worker takes jobs when it has room; nobody names a host, and losing a
  machine never loses work.
- **Capability routing.** Jobs that need a GPU, lots of RAM or a given OS go only to hosts that have it.
- **Agent-agnostic.** The first runner uses the Claude Agent SDK with the login each machine already has; any other
  agent (a script, an agent built with another framework) plugs in through a small runner contract.
- **Quota-aware.** torca can leave headroom on a subscription, pauses when quota runs out and resumes later. It never
  marks a ticket failed because of quota.
- **Safe by default.** Tickets are claimed exactly once; torca stores no agent credentials; agents never see push or
  tracker tokens; workspaces are cleaned up after each job.

## Names you will meet

| Name | What it is |
|---|---|
| **torca bridge** | The controller: the always-on machine that decides what runs next |
| **torca worker** | The program `torca worker join` installs on each worker machine |
| **torca tickets** | The built-in tracker (SQLite); GitHub Issues is the other tracker |
| **torca repos** | The built-in code store on the torca bridge, where result branches arrive for review; it never pushes, and `torca promote` sends reviewed branches to GitHub as pull requests |
| **Watchkeeper** | The health checker on each worker; it stops the worker taking jobs when something is wrong |

Generic terms keep their usual meaning: pool, worker, tracker, publisher, runner, gateway.

## Planned releases

| Release | Scope |
|---|---|
| M0, spike | Verify the Prefect 3 and Claude Agent SDK behaviours the design relies on |
| Release 1 (`v0.1.0`) | torca tickets (default) and GitHub Issues (opt-in), branches in torca repos or GitHub pull requests, promotion of torca repos branches to GitHub pull requests, Claude Agent SDK and shell runners, `torca up` with an embedded Prefect server, `worker join`, capability routing, quota pause and reserve, review flow, remote CLI over SSH |
| Release 2 (`v1.0.0`) | Gateway with per-machine tokens, fair share and budgets, more trackers, forges and runners, batch promotion, merge gate, sandboxing, WSL2 and macOS services, PyPI |

1 | Fair share, budgets, more trackers/forges/runners, merge gate, sandboxing, WSL2 and macOS workers |

## License

[Apache-2.0](LICENSE)
