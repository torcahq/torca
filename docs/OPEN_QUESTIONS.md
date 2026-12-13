# Open questions

Decisions the spec could not make with confidence. Each has a recommended default, which is what `SPEC.md` assumes.
Q2–Q4 depend on Prefect behaviour and are settled by the M0 spike (SPEC §8.9, §13); the rest need the owner's call.

## Needs a check against the pinned Prefect version

### Q2. Which Prefect version is the floor, and do assumptions V1–V11 hold on it?
The spec was written from knowledge of Prefect 3 without running it. Eleven behaviours are marked **[verify]**
(module-path entrypoints without pull steps, deployment concurrency limits in OSS, a flow rescheduling its own run,
updating tags on a running flow run, variable size limits, worker heartbeat fields, lease-based concurrency slots,
heartbeat events and proactive automations in OSS, pool pause semantics, crash reporting by the process worker,
idempotency-key behaviour of `run_deployment`).
**Default:** pin to the version already used in the reference (3.9.x) as the floor, spend day 0 on the spike, and use
the listed fallback for anything that fails. **Why:** every assumption has a fallback that uses only flow runs, tags,
queues and variables, so no result of the spike changes the architecture.

### Q3. How should a host decline a run it has already pulled?
Options: (a) the job flow sets its own run back to Scheduled with a delay; (b) the run ends as Cancelled/`Declined`
and the dispatcher resubmits; (c) a custom worker subclass that skips polling while guards fail.
**Default:** (a), with the supervisor stopping the worker child when idle and unhealthy; fall back to (b) if (a) is
not a permitted transition. **Why:** (a) and (b) use only public API. (c) is the cleanest behaviour but depends on
worker internals that change between Prefect releases.

### Q4. Is the Prefect database an acceptable transport for ticket text and results?
JobSpec carries the ticket title/body and JobResult carries the agent summary, both as flow-run parameters, readable
by anyone who can reach the unauthenticated OSS API.
**Default:** yes, with the API bound to a private network and a size cap. **Why:** it removes any need for shared
storage or tracker tokens on hosts. If ticket text is sensitive, the alternative is to give hosts a read-only
tracker token and send only the item reference; this is a contained change in the job flow.

## Needs the owner's decision

### Q1. Project name
**Decided (owner, 2026-12-13): `torca`** (Ticket ORChestrAtor). Checked 2026-12-13: free on PyPI and npm; no GitHub
repository with that exact name. CLI `torca`, config `torca.toml`. Tagline: "Ticket orchestration for AI coding
agents. Pulls work from your tracker, runs it on your own machines, reports back. Built on Prefect."

### Q5. What happens to partial work when quota runs out mid-job?
Options: discard; push a WIP branch and start the next run from the base branch; push a WIP branch and start the
next run from it; resume the agent session on the same host.
**Default:** push a WIP branch (`on_quota_partial = "wip_branch"`), next run starts fresh from base. **Why:** nothing
is lost, and a fresh start avoids building on a half-finished state the next agent run did not create. Session
resume is tied to one host and one CLI and is left for later.

### Q6. Default task retries
Should a `task_failed` ticket be retried automatically?
**Default:** no (`task_attempts = 1`); the ticket becomes `blocked` with the agent's summary. **Why:** a second
identical run usually costs the same and fails the same way; the reference reached the same conclusion
(`retry.max = 0`). Infra failures retry three times because they are not the ticket's fault.

### Q7. Verify failure: draft PR or failure?
**Default:** open a draft PR with the test output (`on_fail = "draft_pr"`). **Why:** the diff is usually worth a
human look, and a draft cannot be merged by accident. Teams that want only green PRs set `"fail"`.

### Q8. Who opens the PR: the host or the controller?
The spec lets the host push and open the PR (one repo-scoped forge token per host) and keeps tracker tokens on the
controller.
**Default:** host opens the PR. **Why:** the host needs push rights anyway, and the PR appears even if the
controller is down. The alternative (host only pushes, controller opens the PR) narrows the host token to
contents-write but adds a failure point; worth it only where host trust is low.

### Q9. Quota scope: per account, per host, or per runner type?
A subscription login may be shared by several hosts or be separate per host.
**Default:** an `account` label per host and runner (`runners.<r>.account`, default `"default"`); a quota pause
covers the account label. **Why:** it handles both cases with one field. The owner must label hosts correctly; a
wrong label only causes an unnecessary or a missing pause, never a blocked ticket.

### Q10. How is quota detected and how is "resumed" confirmed for subscription plans?
Detection relies on text patterns in CLI output, which change between CLI versions. The probe for auto-resume must
not itself spend meaningful quota, and no stable, documented "am I rate-limited?" command is known for every CLI.
**Default:** shipped, versioned pattern tables with fixtures, extendable in config; resume at the parsed reset time
or after `default_pause`, then let the first real job be the probe (if it hits quota again, the pause is renewed with
doubled duration, capped at 6 h). **Why:** avoids inventing a probe that may not exist; costs at most one short failed
start per pause cycle.

### Q11. Default sandbox mode
**Default:** `runner` (rely on the agent CLI's own permission and sandbox settings) for the MVP, `bwrap` recommended
on Linux from v1. **Why:** works on every platform on day one. It does not isolate the project's verify commands,
which is acceptable for the owner's own repositories and not for untrusted ones — the spec says so in the security
section.

### Q12. Ledger: SQLite on the controller, or Prefect only?
**Default:** SQLite ledger for budgets, audit and notification dedup. **Why:** summing cost and counting attempts
through Prefect queries is slow and depends on run retention. The cost is one more file to back up; it is derived
data and can be rebuilt in part.

### Q13. Should the tool understand dependencies between tickets?
The reference resolved `deps[]` itself. The spec declares this a tracker concern.
**Default:** no dependency logic in the core; adapters may hide items whose dependencies are open (the GitHub
adapter could honour `Depends on #n` later). **Why:** keeps the "not a tracker" non-goal honest. If the owner's
workflow relies on dependency chains, this should move into v1 as an adapter feature.

### Q14. Who may trigger work on public repositories?
**Default:** only items whose ready label was applied by a user with write access (or one on `allowed_actors`);
for the MVP, document that public repos are unsupported until this check exists (v1). **Why:** otherwise anyone who
can label or file an issue can run code on the pool.

### Q15. Look-ahead size and poll interval
**Default:** `lookahead = 2` per route, intake every 30 s, plus an immediate pass after each finished job. **Why:**
keeps almost nothing queued (clean pauses, late priority decisions) while refilling freed slots within seconds.
With many hosts per route the right value is closer to the number of hosts; it may be better to derive it from
fresh host reports automatically.

### Q16. Windows without WSL2
**Default:** not supported; Windows hosts join through WSL2 with systemd enabled. **Why:** process groups, signals,
bubblewrap and the agent CLIs' own support are all Unix-centred.

### Q17. One controller only
**Default:** a single controller, no leader election; a second one started by mistake is harmless (SPEC §3.6).
**Why:** when the controller is down nothing is lost, only delayed. High availability belongs to "later".

### Q18. Per-job log access
Full agent logs stay on the host that ran the job; Prefect holds a redacted tail and a summary artifact.
**Default:** keep it that way; optional archive path per host. **Why:** no shared storage and no SSH between hosts.
If reading full logs centrally matters, the simplest addition is an upload of `logs/` to a configured
S3-compatible or WebDAV target in cleanup stage 3.
