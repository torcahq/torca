# Forges

A **forge** is where pull requests live: GitHub today, GitLab and Gitea later. Promote (see [promote.md](promote.md))
talks to the forge only through the `Forge` protocol in `torca.forges`, so any publisher plug-in that implements it
can be named in a project's `promote_via`.

## The protocol

| Method | Returns | What it does |
|---|---|---|
| `git_auth(repo)` | `SecretValue` or `None` | The token git pushes with (handed to git through an askpass helper, never written to disk). |
| `open_pull_request(req)` | URL | Finds the open pull request of `req.branch` or opens it (draft, labels). The branch is already pushed. A second call returns the same URL. |
| `find_pr(repo, head)` | `PullRequest` or `None` | The pull request of `head`: the open one, else a merged one, else the latest closed one. |
| `pr_state(repo, head)` | `open`, `merged`, `closed` or `none` | The state of that pull request; `none` when there is none. |
| `check_status(repo, head)` | `CheckStatus` | The combined CI checks of `head`: `state` (`pending`, `green`, `red`, or `none` without checks), the names of the `failing` checks and a `url`. |
| `merge(repo, pr_url, method)` | `MergeResult` | Merges with `merge`, `squash` or `rebase`. A refused merge does not raise: `merged` is false and `reason` is `conflict`, `not_mergeable`, `checks` or `denied`. On success `reason` is `ok` and `sha` is the new commit. |
| `healthcheck()` | `CheckResult` | Forge reachable and token valid. |

Credential problems raise `PublisherAuthError`, everything else `PublisherError` (both in `torca.plugins`).
`is_forge(obj)` tells whether an object or a plug-in class has every method.

### Optional: the merger methods

A forge that can run the [merger](merger.md) also has these methods (`torca.forges.MergerForge`, found with
`isinstance`; `merger_support(obj)` says what a forge lacks). A forge without them works as before.

| Method | Returns | What it does |
|---|---|---|
| `open_pulls(repo)` | `OpenPulls` | Every open pull request in one read, with title, author, labels, review decision, checks and base heads. |
| `merge_at(repo, pr_url, *, base, expected_head, method, title, message)` | `GuardedMerge` | Merges only while the head is `expected_head`, with that commit title and message. `outcome` is `merged`, `head_moved`, `already_merged`, `closed`, `conflict`, `not_mergeable`, `branch_rule`, `workflow_refused`, `denied` or `refused` (a `base` of `main`, `master`, `production` or `release/*`, or not the pull request's base: no call is made). |
| `merged_pull(repo, pr_url)` | `MergedPull` or None | The base branch and the merge commit of a merged pull request; None when it is not merged. A read: it never merges. |
| `contains(repo, sha, commit)` | `bool` | Whether `commit` is `sha` or one of its ancestors. One read. |
| `retarget(repo, pr_url, base)` | `Retarget` | Changes the base of an open pull request: `retargeted`, `unchanged`, `not_open`, `refused` or `denied`. |
| `delete_branch(repo, name, expected_head, *, branch_prefix)` | `BranchDelete` | Deletes a branch under `<branch_prefix>/` that is still at `expected_head`: `deleted`, `gone`, `kept` (protected, or the base of an open pull request), `moved`, `outside_prefix` (no call) or `denied`. |

`torca.testing.conformance.merger.MergerForgeConformance` is their suite (it includes `ForgeConformance`).

`torca promote` builds the forge from the plug-in table with the `type` of the `promote_via` publisher, and refuses a
publisher that is not a forge.

## GitHub

The `github` publisher is a forge. `check_status` and `find_pr` read with `read_token` (or `token`); `merge` uses the
write `token`. With `auth = "app"` both use an installation token.

### Required checks

`check_status` reads the check runs and the commit statuses of the head. Which of them count is set by
`required_checks`:

```toml
[publishers.github]
type = "github"
token = "env:GITHUB_TOKEN"
required_checks = ["ci / test", "ci / lint"]   # default: "branch_protection"
```

- `"branch_protection"` (default): the required status checks of the project's base branch. GitHub shows them only to
  a token with admin access to the repository (fine-grained: *Administration: read*). When it answers 403 or 404 (not
  allowed, not protected or no required checks), **all checks** count and `CheckStatus.detail` says so. Repository
  rulesets are not read.
- A list: these check run names and status contexts. An empty list means all checks count.

With required names, a failing one gives `red` (with the names), else a running or not yet reported one gives
`pending`, else `green`; other checks are ignored. Without any, every check counts, and a head without checks is
`none`. A check run passes with the conclusion `success`, `neutral` or `skipped`.

Reading checks needs a token that may read check runs and commit statuses. The GitHub App of
[github-app.md](github-app.md) does not ask for *Checks* or *Commit statuses* access, so with `auth = "app"` GitHub may
refuse `check_status` (`PublisherAuthError`).

Nothing in torca calls `check_status` yet, and the publisher that torca builds from the config does not receive
`required_checks`: it uses the default until the merge gate passes it on.

### Merge

| GitHub answers | `reason` |
|---|---|
| 200 | `ok` |
| 403 | `denied` |
| 409 (conflict, or the head changed during the merge) | `conflict` |
| 405, and the pull request conflicts with its base | `conflict` |
| 405 naming a status check | `checks` |
| any other 405 (draft, closed, already merged, method not allowed, missing review) | `not_mergeable` |

Any other error raises, as for every call. `merge` does not pin the head commit: commits pushed after `check_status`
are merged too. `merge_at` does: it sends the checked commit as `sha`, and GitHub answers 409 when the head no longer
matches (`head_moved`).

## Testing a forge

`torca.testing.fake_forge.FakeForge` is an in-memory forge for tests. Mark a branch as pushed with
`seed_branch(repo, head)`, script the checks of a head with `script_checks(head, ["pending", "green"])` (one state per
`check_status` call, the last one repeats), script merge results with `script_merge(pr_url, MergeResult(...))`, and
close a pull request with `close(pr_url)`. Every protocol call is recorded in `calls`.

`torca.testing.conformance.forge.ForgeConformance` is the suite every forge must pass. Subclass it in a class whose
name starts with `Test` and fill in the hooks; it needs nothing from torca's own `tests/`:

```python
from torca.testing.conformance.forge import ForgeConformance


class TestMyForge(ForgeConformance):
    def make_forge(self):
        return MyForge(token="env:MY_FORGE_TOKEN")

    def seed_branch(self, head): ...  # push a commit on `head`
    def close_pr(self, pr_url): ...  # close without merging
    def set_checks(self, head, state): ...  # make the checks of `head` read `state`
    def make_conflict(self, head): ...  # make the pull request of `head` conflict with its base
```

Set the class attribute `repo` to the repository the tests may open pull requests in. The suite checks that opening a
pull request is idempotent, that `find_pr` finds it, the `open`, `merged` and `closed` states, checks going from
`pending` to `green` and to `red`, a successful and a conflicting merge, and the shape of `healthcheck`.
`tests/conformance/test_fake_forge.py` runs it against `FakeForge`.
