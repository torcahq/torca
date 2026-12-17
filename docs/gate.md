# Merge gate

With many agents finishing work at once, merging their pull requests by hand, or all at once, can leave the base branch
red: each pull request passed CI on its own, but not on top of the others. The **merge gate** waits for CI and merges a
project's pull requests **one at a time**, so the base branch stays green.

The gate works on projects whose results are promoted from torca repos (see [promote.md](promote.md)): it merges on
GitHub with the token of the project's `promote_via` publisher. It runs on the Bridge, inside the reconcile pass, which
is already serial; no extra Prefect deployment is needed.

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

## How it runs

The gate is the reconcile step `gate` (`src/torca/core/steps/gate.py`): every reconcile pass, after the built-in
checks, it runs one gate pass over the projects with `gate.enabled`. Projects without it are not looked at. The forge
of a project is its `promote_via` publisher, built as `torca promote` builds it, with the publisher's write
credentials (`token` or the GitHub App), once per publisher and pass.

Because reconcile marks a merged pull request `done` before the steps run, a merge shows up as `done` on the next
pass, and only then is the next ticket the head. Across passes, green, red and green tickets are therefore handled
strictly one at a time: the first is merged and becomes `done`, the second is blocked naming its failing check, then the
third is merged and becomes `done`. A pull request merged by a person outside the gate also becomes `done` through
reconcile, and the gate moves on to the next ticket.

A `promote_via` publisher that cannot be loaded, or is not a forge, skips its projects; like a failed forge or tracker
call, it is named in the pass's `skipped` list (`step torca.core.steps.gate: ...`), and the other gated projects still
run.

## Idempotent

Every action is recorded as an event (`gate.waiting`, `gate.merged`, `gate.blocked`, `gate.denied`) whose dedup key is
`gate:<ticket>:<head sha>:<action>`; the head sha is the commit the promote pushed. A notice is only sent when its
event is new, so passes that find the same state do nothing new.
