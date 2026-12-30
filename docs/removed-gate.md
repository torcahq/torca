# The merge gate, the batch train and `torca review`: where they went

Merging is not torca's job. The merge gate (merging a pull request when CI is green), the batch train (testing
several approved results together and landing them), `torca review` and the batch-promote steps were the first
generation of merging inside torca. They are no longer part of torca.

## What to do

- Merge pull requests with the forge itself (auto-merge, a merge queue, branch protection with required checks) or
  by hand. The Bridge watches the pull request and the base branch: when a result is merged, its ticket becomes
  `done` ([landing](landing.md)).
- Drop `[gate]` from `torca.toml` and `gate` from each project. Torca ignores them and says so in
  `torca config validate` (also in `--json` as `warnings`), in `torca config migrate` and `torca doctor`, and in the
  log when a service starts ("no longer part of torca, ignored"); a Bridge and its workers can be upgraded one after the other on their present files.
- A ticket that waits `in_review` is closed by the landing watch when its pull request is merged. `torca review` is gone.

## What stays

- The landing watch and the landing steps ([landing.md](landing.md)): a merged pull request closes its ticket,
  conflicts are acted on, a superseded result is closed.
- `promote_via`: the `github`, `gitea` or `gitlab` publisher the Bridge reads pull requests through.
- The `merge` runner (`type = "merge"`) for the rebuild after a conflict.
- Old rows. No store migration drops a table. `gate.*` events (`gate.merged`, `gate.blocked`, `gate.denied`,
  `gate.waiting`, `gate.batch_*`) stay in the store and are listed as before; they stay in the web contract as
  optional event names, and the Bridge no longer sends new ones. The `gate_state` of a web `result` record stays
  optional. `torca backup` keeps everything the store has.
- The `gate_failed` notice kind stays accepted in notification rules; nothing sends it any more.
- Late test results of the batch train (job keys with the tracker `train`) are ignored when they arrive.
