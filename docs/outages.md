# GitHub outages

Workers on the torca repos path never talk to GitHub. Two things on the Bridge do, and both try again on their next
pass, so an outage loses nothing. torca tells you about it once. It pauses nothing.

| Source | What a pass is | Notice |
|---|---|---|
| `feeder:<tracker>` | one run of the GitHub Issues feeder and sync | `feeder_down` |
| `forge:<publisher>` | the `promote = "on_pass"` step of one reconcile run | `forge_down` |

- After **3 failed passes in a row** you get one notice. Each outage gets one, however long it lasts.
- On the first successful pass after that you get one `resumed` notice: `GitHub reachable again; N passes failed.`
- A successful pass before the third failure resets the count, with no notice.

## What counts as a failure

GitHub is unreachable, answers with a server error (5xx), or says the rate limit is used up. One such error makes the
whole pass a failed one, even if other requests in it succeeded.

A rejected token (401, or 403 that is not a rate limit) is not an outage and is not counted. Neither is a request
GitHub refuses for another reason, such as a repository it does not find. See [connect-github.md](connect-github.md)
to replace a token.

A pass that asks GitHub nothing changes nothing. In particular, after a `forge_down` the `resumed` notice comes with
the next successful promotion by reconcile: if no result is waiting by then (for example because you ran
`torca promote` yourself), it comes with the next one.

`torca promote` run by hand is not counted, and neither are reconcile's pull request checks.

The counters are `outage.state` events in the Bridge store. The channels are those of `[notify]`.
