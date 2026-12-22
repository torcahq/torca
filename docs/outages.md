# GitHub outages

Workers on the torca repos path never talk to GitHub. Workers with a `github` publisher do, when a job publishes; see
[Jobs that publish](#jobs-that-publish). Two things on the Bridge do too, and both try again on their next pass, so
an outage loses nothing. torca tells you about it once. It pauses nothing.

| Source | What a pass is | Notice |
|---|---|---|
| `feeder:<tracker>` | one run of the GitHub Issues feeder and sync | `feeder_down` |
| `forge:<publisher>` | the `promote = "on_pass"` step of one reconcile run | `forge_down` |

- After **3 failed passes in a row** you get one notice. Each outage gets one, however long it lasts.
- On the first successful pass after that you get one `resumed` notice: `GitHub reachable again; N passes failed.`
  A `forge:<publisher>` of type `gitea` or `gitlab` is named `Gitea` or `GitLab` in both notices instead.
- A successful pass before the third failure resets the count, with no notice.

## What counts as a failure

GitHub is unreachable, answers with a server error (5xx), or says the rate limit is used up. For Gitea and GitLab:
the server is unreachable, answers 5xx, or answers 429. One such error makes the
whole pass a failed one, even if other requests in it succeeded.

A rejected token (401, or 403 that is not a rate limit) is not an outage and is not counted. Neither is a request
GitHub refuses for another reason, such as a repository it does not find. See [connect-github.md](connect-github.md)
to replace a token.

A pass that asks GitHub nothing changes nothing. In particular, after a `forge_down` the `resumed` notice comes with
the next successful promotion by reconcile: if no result is waiting by then (for example because you ran
`torca promote` yourself), it comes with the next one.

`torca promote` run by hand is not counted, and neither are reconcile's pull request checks.

The counters are `outage.state` events in the Bridge store. The channels are those of `[notify]`.

## Jobs that publish

A job that publishes to GitHub (push, then find or open the pull request) does not fail when GitHub cannot serve it
now. It waits and publishes again, without a new agent run and without a new verify. GitHub counts its rate limit
per account, so another program that uses the same account can use it up while a job runs.

| GitHub answers | The job waits |
|---|---|
| 403 or 429 with `x-ratelimit-remaining: 0` (the limit is used up) | until `x-ratelimit-reset`, plus 1 to 30 random seconds |
| 403 or 429 with `retry-after` (a secondary limit) | the seconds it names, plus 1 to 30 random seconds |
| 429, or 403 that says "rate limit", naming no time | one minute, plus 1 to 30 random seconds |
| 5xx, or no answer (also a `git push` that cannot reach GitHub) | 30 s, then 60 s, 120 s ... at most 10 minutes each |

The random seconds keep all workers from coming back in the same second.

- The longest wait in total is **65 minutes**, one full window of GitHub's hourly limit and a little. After it the
  job ends `infra_failure` with `publish failed: … (gave up after N tries in M min)`, as before.
- While it waits the phase stays `publishing`. Each wait writes one line to the job's log, with the reason and the
  time of the next try: `publish (pull request) waits 612 s, next try at 2026-12-21T14:05:12+00:00: GitHub answered
  403 for GET /repos/…/pulls: API rate limit exceeded …`. `torca status` shows the phase only.
- `meta.json` stays fresh, so the Watchkeeper does not take the job for a lost one. The worker's heartbeat goes on
  as for any running job, so the lease holds.
- A cancel ends the wait at once (`cancelled`). The fencing check runs again before each push and pull request
  call, so a job whose run was taken away meanwhile publishes nothing.
- A branch that is already pushed is not pushed again, and an existing pull request of the same head is used.
- The wait comes after the agent has finished, so it does not count against the runner's `timeout_s`.
- The job keeps its slot while it waits. A wait is bounded, the workspace stays where it is, and while GitHub's limit
  is used up any other job on the same account could not publish either.

A rejected token (401, or 403 that is not a rate limit) is `auth_expired` at once, with no wait. A request GitHub
refuses for another reason is `infra_failure` at once.

The same reading of GitHub's answers applies to the Bridge's merge (a used-up limit is an outage, never `denied`)
and to `torca worker check` (`forge_tokens`: a secondary limit is "could not reach GitHub", not "no token can read
it").
