# The merger

For a project that turns it on (`[projects.<name>.merger] enabled = true`), torca merges the
project's pull requests into the project's integration branch (its `base_branch`), tests the
result and repairs what broke. It is off by default; with no project that has it on, nothing
changes. The merging step itself comes in a later release; today torca validates the setting,
checks the credential in `torca doctor`, and the forges have the methods the step will use.

## Never a production branch

torca never merges into `main`, `master`, `production` or `release/*` by itself. `torca config
validate` refuses `merger.enabled` on a project whose `base_branch` is one of them, and the
merge function refuses again at call time, as it does for a pull request whose base is not the
project's `base_branch`. There is no key to allow it. To gate a production branch with torca,
use the [merge gate](gate.md), which is a separate, deliberate choice.

## What the forge does

A forge publisher that can run a merger has these optional methods
(`torca.forges.MergerForge`); a publisher without them works as before, and validation says
that it cannot run a merger.

- `open_pulls`: one read of all open pull requests of a repository per pass (see
  [landing.md](landing.md)), with title, author, labels, review decision, the combined checks
  of the head and the head of each base branch. Checks or a review decision that the credential
  may not read are `unknown`, never "none"; the rest of the answer is used.
- `merge_at`: merge only while the head is the commit that was checked. On GitHub the call
  sends it as `sha` ("SHA that pull request head must match to allow merge"); GitHub answers
  409 when the head moved. Each answer is its own result: `merged`, `head_moved`,
  `already_merged`, `closed`, `conflict`, `not_mergeable`, `branch_rule` (a rule of the base
  branch refused it), `workflow_refused` (it changes `.github/workflows/` and the credential has
  no right on workflows: merge it by hand, torca does not try again), `denied` (the credential may not), `refused` (torca refused before any
  call). The merge commit gets a title and message; titles come from outside, so they are
  redacted and cut.
- `retarget`: change the base branch of an open pull request.
- `delete_branch`: delete a branch only when it is under the project's `branch_prefix` and
  still at the expected commit. GitHub's delete takes no expected commit, so torca reads the
  branch first; a protected branch and the base of another open pull request are `kept` (GitHub
  closes a pull request whose base goes), a missing one is `gone`.

On GitHub, writes go one at a time, at least a second apart, with the Bridge's write
credential (the publisher's `token`, or its [GitHub App](github-app.md)). An answer with
`retry-after` (a secondary rate limit) stops every write of that credential until the time
GitHub named; the pass ends and the next one tries again.

## Set-up

- Give the Bridge a GitHub App or a token with **contents** and **pull requests**
  read/write on exactly the project repositories, and nothing on workflows or administration.
  A GitHub App has its own rate limit, separate from the people's and the workers' tokens.
- Keep the production branch protected (pull request required), and keep the merger's token
  or app off every bypass list.
- `torca doctor` checks, without merging anything, that the credential may write to each
  merger project's repository and warns when it has admin rights.
