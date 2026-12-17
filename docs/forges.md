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

`torca promote` builds the forge from the plug-in table with the `type` of the `promote_via` publisher, and refuses a
publisher that is not a forge. Until GitHub gets `check_status` and `merge`, the `github` publisher is accepted because
it has the two methods promote calls (`git_auth` and `open_pull_request`).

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

    def seed_branch(self, head): ...      # push a commit on `head`
    def close_pr(self, pr_url): ...       # close without merging
    def set_checks(self, head, state): ...  # make the checks of `head` read `state`
    def make_conflict(self, head): ...    # make the pull request of `head` conflict with its base
```

Set the class attribute `repo` to the repository the tests may open pull requests in. The suite checks that opening a
pull request is idempotent, that `find_pr` finds it, the `open`, `merged` and `closed` states, checks going from
`pending` to `green` and to `red`, a successful and a conflicting merge, and the shape of `healthcheck`.
`tests/conformance/test_fake_forge.py` runs it against `FakeForge`.
