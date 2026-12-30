# Merge gate

With many agents finishing work at once, merging their pull requests by hand, or all at once, can leave the base branch
red: each pull request passed CI on its own, but not on top of the others. The **merge gate** waits for CI and merges a
project's pull requests **one at a time**, so the base branch stays green.

The gate works on projects whose pull requests a worker opens: it merges on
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
publisher = "github"
promote_via = "github"

[projects.web.gate]
enabled = true            # default false
method = "rebase"         # optional: overrides [gate] for this project
```

`[projects.<p>.gate]` takes the same keys as `[gate]`, as overrides. `enabled = true` without `promote_via` is refused by
`torca config validate`.

## What one pass does

For each gated project:

1. **The queue** is the project's `in_review` tickets with a pull request, oldest first. A ticket the gate has already merged, or whose pull request is no longer open, is skipped:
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
`gate:<ticket>:<head sha>:<action>`; the head sha is the commit the worker pushed. A notice is only sent when its
event is new, so passes that find the same state do nothing new.

## In the reconcile pass

Each pass, for each gated project, the step builds the forge from the project's `promote_via` publisher (its plug-in
type and its `token`) and handles the head of the queue. At most **one pull request per
project is merged in a pass**. A merged ticket stays `in_review` until the next pass, whose pull request check sees the
pull request merged and marks the ticket `done`; the gate then moves on to the next ticket. So three tickets with a pull request
whose checks come back green, red and green end with the first and third `done` and the second `blocked`, its comment
naming the failing check, each handled in turn.

A pull request merged by a person, outside the gate, is handled the same way: the pull request check marks its ticket
`done`, and the gate takes the next ticket as the head.

A forge, tracker or store call that fails skips that project for the pass; the pass lists it in its skipped checks
(`step torca.core.steps.gate: <project>: <reason>`) and the other projects still run.

## Batch train

Merging results one at a time makes every other open result out of date: CI runs again for each, and most of its time
is spent on runs that are thrown away. With `mode = "batch"` the gate lands **every approved result with one test run
per batch** instead. It needs `promote_via`.

> **torca repos projects only.** The batch train only runs for a project that has a torca repos entry, and torca
> repos is removed ([where it went](removed-repos.md)): nothing can create an entry now. `mode = "batch"` still
> loads, with a warning from `torca config validate` and in the log, but a new batch project lands nothing. Use
> `mode = "serial"`.

```toml
[runners.merge]
type = "merge"            # the test job's runner: no agent

[projects.web.gate]
enabled = true
mode = "batch"            # default "serial"
max_batch = 12            # default 12
test = ["make test"]      # default: [projects.web.verify] commands
```

Each reconcile pass, for each batch project (`torca.core.train`, `torca.core.train_jobs`):

1. **The queue** is the project's `in_review` results with a result branch that are **approved**:
   the ticket has the label `approved`, or the `promote_via` forge reports its pull request approved (a forge plug-in
   may offer the optional method `review_approved(repo, head)`). A result whose head already failed is skipped; a new
   push gives a new head, which is tried again. The order is priority (highest first), then age; at most `max_batch`.
2. **The identity guard** leaves out a result with a commit whose author or committer e-mail is not allowed by the
   project's `allowed_emails` (`[projects.<p>.git]`); it counts as failed at that head.
3. **The candidate** is the base plus every result as a `--no-ff` merge commit, in that order, built in the entry as
   `<prefix>/batch/train-<key>`. A result that conflicts is left out; the rest go on. If it also conflicts when built
   alone on the base, it is handed to the [landing actions](landing.md#acting-on-a-conflict) as a `landing.conflict`;
   if it conflicts only with another result of the batch, it waits for the next pass (once the others have landed, the
   train or the landing checks see the real conflict, if any).
4. **The test** is one job on a worker: the first `[runners.*]` of type `merge` with the option `empty_commit`, the
   `test` commands as its verify (`on_fail = "fail"`), and a push of its own branch `<candidate branch>-r<run>` in the
   entry (the train lands the candidate commit it built, never the job's). It uses the worker's clone and push rights;
   the Bridge never runs project code. The job's result is recorded for the candidate (`gate.batch_tested`): `success`
   is green, a `timeout` or a failed verify is red. A job that ends without a verdict (declined, lost, an
   infrastructure failure, or a `task_failed` that is not a test failure, such as an identity refusal or a merge-runner
   error) is started again, at most 3 times, then counts as red.
5. **Green**: the base on the forge is fast-forwarded to the candidate (never forced). Each result then becomes `done`
   through the normal reconcile path: check (f2) sees its branch merged into the base, or (f) its pull request merged.
   **Red**: the set is split in halves, both halves are tested at once, and the search goes on in the red halves until
   the failing results are found (one bad result among 8 takes at most 7 runs). They stay `in_review` with a comment
   and a `gate_failed` notice. The largest passing set lands after one confirming run of it; if that run is red too
   (the results only fail together), the largest set already tested green lands.
6. **A moved base**: if the base moved while the candidate was tested, or the push is refused as not a fast-forward,
   the candidate is rebuilt on the new tip and tested again, at most 3 times per pass.

Test results are kept by candidate key (the base commit and every result's head), so a pass that finds a test still
running returns, and a later pass carries on from there; the same candidate is never tested twice. The events are
`gate.batch_started`, `gate.batch_landed` and `gate.batch_failed` (with the ticket ids), `gate.batch_red` per failed
result and head, and `gate.batch_submitted`, `gate.batch_tested` and `gate.batch_test_lost` per candidate.
