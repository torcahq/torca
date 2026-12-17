# Merge gate

With many agents finishing work at once, merging their pull requests by hand, or all at once, can leave the base branch
red: each pull request passed CI on its own, but not on top of the others. The **merge gate** waits for CI and merges a
project's pull requests **one at a time**, so the base branch stays green.

The gate works on projects whose results are promoted from torca repos (see [promote.md](promote.md)): it merges on
GitHub with the token of the project's `promote_via` publisher. It runs on the Bridge, inside the reconcile pass, which
is already serial; no extra Prefect deployment is needed.

The gate is the reconcile step `gate` (`torca.core.steps.gate`): every reconcile pass runs it once, after the built-in
checks. Projects without `[projects.<p>.gate] enabled = true` are not touched.

## Configuration

```toml
[gate]
ci_timeout_s = "1h"       # how long checks may stay pending (default 3600)
method = "squash"         # merge, squash or rebase (default squash)
# required_checks = ["unit", "lint"]  # unset: any failed check blocks

[projects.web]
repo = "https://github.com/example-org/web.git"
publisher = "repos"
promote_via = "github"

[projects.web.gate]
enabled = true            # default false
method = "rebase"         # optional: overrides [gate] for this project
```

`[projects.<p>.gate]` takes the same keys as `[gate]`, as overrides. `enabled = true` without `promote_via` is refused by
`torca config validate`.

## What one pass does

For each gated project:

1. **The queue** is the project's `in_review` tickets with a pull request, oldest promotion first (the time of their
   `item.promoted` event). A ticket the gate has already merged, or whose pull request is no longer open, is skipped:
   the reconcile pass moves it to `done` or `blocked` from the pull request's state.
2. Only **the head** of the queue is handled. The others wait for the next passes.
3. The head's CI checks decide:

   | Checks | What the gate does |
   |---|---|
   | pending (or none yet) | waits; after `ci_timeout_s` from when the gate first saw this head, blocks the ticket (`ci timeout`) |
   | red | blocks the ticket, naming the failing checks in a comment |
   | green | merges the pull request with `method` |

   With `required_checks` set, only a failed check in that list blocks; a head whose failed checks are all outside it
   waits, and blocks with `ci timeout` if it stays that way.
4. **The merge result:**

   | Result | What the gate does |
   |---|---|
   | merged | records `gate.merged`; the ticket stays `in_review` until reconcile marks it `done` from the pull request |
   | conflict, not mergeable | blocks the ticket with the reason |
   | checks not green | waits; after `ci_timeout_s` from when the gate first saw this head, blocks the ticket (`merge refused: checks (ci timeout)`) |
   | denied (the token may not merge) | sends a `gate_failed` notice and changes nothing; it tries again next pass |

Every block sends a `gate_failed` notice and leaves a comment with the pull request, the reason and how to requeue the
ticket (`torca ticket requeue <id>`).

## Idempotent

Every action is recorded as an event (`gate.waiting`, `gate.merged`, `gate.blocked`, `gate.denied`) whose dedup key is
`gate:<ticket>:<head sha>:<action>`; the head sha is the commit the promote pushed. A notice is only sent when its
event is new, so passes that find the same state do nothing new.

## In the reconcile pass

Each pass, for each gated project, the step builds the forge from the project's `promote_via` publisher (its plug-in
type and its `token`, as `torca promote` does) and handles the head of the queue. At most **one pull request per
project is merged in a pass**. A merged ticket stays `in_review` until the next pass, whose pull request check sees the
pull request merged and marks the ticket `done`; the gate then moves on to the next ticket. So three promoted tickets
whose checks come back green, red and green end with the first and third `done` and the second `blocked`, its comment
naming the failing check, each handled in turn.

A pull request merged by a person, outside the gate, is handled the same way: the pull request check marks its ticket
`done`, and the gate takes the next ticket as the head.

A forge, tracker or store call that fails skips that project for the pass; the pass lists it in its skipped checks
(`step torca.core.steps.gate: <project>: <reason>`) and the other projects still run.
