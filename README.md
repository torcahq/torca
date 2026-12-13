# torca

**Ticket orchestration for AI coding agents.** torca pulls work from your tracker, runs it as coding-agent jobs on
your own machines, and reports the results back. Built on [Prefect](https://www.prefect.io/).

> **Status: specification stage.** Nothing is implemented yet. The design is in [`docs/SPEC.md`](docs/SPEC.md);
> decisions still open are in [`docs/OPEN_QUESTIONS.md`](docs/OPEN_QUESTIONS.md).

## What it does

```
tracker (GitHub Issues, …) ──► torca intake ──► Prefect work pool ──► workers on your machines
        ▲                                                                   │
        └──────────── PR link, status, summary ◄──── torca report ◄────────┘
```

- **Pull-based pool.** Machines join by running a worker (`torca worker install`). Each worker takes jobs when it has
  room; nobody names a host. Losing a machine never loses work.
- **Capability routing.** Jobs that need a GPU, lots of RAM or a given OS go only to hosts that have it.
- **Tracker- and agent-agnostic.** Adapters for trackers (GitHub Issues first), agent CLIs (Claude Code first, then
  others), forges and notifiers.
- **Quota-aware.** When a provider's quota or rate limit runs out, torca pauses the affected work and resumes later.
  It never marks a ticket failed because of quota.
- **Safe by default.** Tickets are claimed exactly once; agents never see push or tracker tokens; workspaces are
  cleaned up after each job.

## Planned milestones

| Milestone | Scope |
|---|---|
| M0, spike | Verify the Prefect 3 behaviours the design relies on |
| M1, MVP | GitHub Issues + file queue trackers, Claude Code + shell runners, one pool with routes, quota pause, CLI, systemd workers |
| M2, v1 | Fair share, budgets, more trackers/forges/runners, merge gate, sandboxing, WSL2 and macOS workers |

See [`docs/SPEC.md` §13](docs/SPEC.md#13-milestones) for acceptance criteria.

## License

[Apache-2.0](LICENSE)
