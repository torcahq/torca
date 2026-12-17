# Promote a story-file batch as one pull request

A story file adds its tickets as one batch (`torca ticket add --from`, see [writing-tickets.md](writing-tickets.md)).
When every ticket of the batch has finished, you can promote them together: one integration branch and one pull
request, instead of one per ticket. The project must promote, as for [a single ticket](promote.md).

```sh
torca promote --batch b-20261217T100000Z-ab12 --dry-run
torca promote --batch b-20261217T100000Z-ab12
torca promote --batch b-20261217T100000Z-ab12 --project app
```

`--project` is needed only when the batch has tickets in more than one project; then only that project's tickets are
promoted.

## What it does

1. Checks that every ticket of the batch is `in_review`, has a result branch and has no pull request of its own.
   Otherwise nothing happens and the error lists every ticket that is not ready.
2. Merges the result branches, in ticket id order, onto the project's `base_branch` into the branch
   `torca/batch/<name>` of the project's torca repos entry (`<branch_prefix>/batch/<name>`). When a branch does not
   merge, the error names the ticket and the conflicting files; nothing is pushed and no ticket changes.
3. Pushes that one branch to the project's `repo`, never forced, as a single promote does.
4. Opens one pull request into `base_branch`, titled `batch <name>: N tickets`, whose body lists every ticket with
   the first line of its result summary. It is a draft when verify failed for any of the tickets.
5. Records an `item.promoted` event for each ticket, with `mode = "batch"` and the pull request's link, and stores the
   link on every ticket. The tickets stay `in_review`.

Running it again after an interruption finishes the same promote: the branch is rebuilt unchanged, the open pull
request is found again and the events are recorded once. `--dry-run` checks the tickets and says what would be done,
without building, pushing or opening anything.

## When the pull request is merged or closed

The reconcile pass asks the forge for the state of each open batch pull request once per pass (step `batch_done`):

- **merged**: every ticket of the batch becomes `done`, as with a single pull request;
- **closed without a merge**: the tickets stay `in_review`; their link to the pull request is removed and each gets a
  comment, so the batch (or single tickets) can be promoted again.
