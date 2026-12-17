# Promote: from torca repos to a GitHub pull request

A project whose publisher has `type = "repos"` delivers its results to torca repos on the Bridge (see
[repos.md](repos.md)), not to GitHub. A finished job leaves its ticket `in_review` with a `torca/…` result branch in the
project's entry and no pull request. **Promoting** pushes that one branch to GitHub and opens its pull request, with the
token of the `type = "github"` publisher named in the project's `promote_via` (see
[configuration.md](configuration.md#torca-repos-and-promote)). Run it on the Bridge.

## Manual promote

```sh
torca promote 12              # one ticket
torca promote 12 14 15        # several tickets
```

For each ticket, torca:

1. checks that the ticket is `in_review`, has a result branch under the project's `branch_prefix` and belongs to a
   project that promotes (publisher `type = "repos"` and a `promote_via`);
2. pushes exactly that branch from the project's entry to the project's `repo`, never forced and never another ref;
3. finds the open pull request of the branch, or opens it into `base_branch`;
4. records an `item.promoted` event and stores the pull request's link on the ticket, which stays `in_review`.

One line per ticket, ordered by ticket id, says what happened: `promoted` (with the pull request), `reused` (the ticket
already had its pull request), `skipped` or `failed` (with the reason). A failed ticket does not stop the others. Add
`--json` for the same as JSON.

## Every waiting result: `--all`

```sh
torca promote --all                  # every project that promotes
torca promote --all --project app    # only project app
```

`--all` takes every `in_review` ticket with a result branch and no pull request. `--project` limits it (or a list of
ids) to one project; a project that does not promote is refused.

## Dry run

```sh
torca promote --all --dry-run
```

`--dry-run` runs the same checks and prints, as `dry_run`, what would be pushed and whether the pull request would be a
draft. It pushes nothing, calls no GitHub API and writes nothing to the store.

## What goes into the pull request

- **Title:** the ticket's title.
- **Body:** the agent's summary of the run, the verify result (`Verify passed.`, `Verify failed.`, or
  `Verify: none configured.`) and the ticket (`tickets:<id>`).
- **Draft:** when the project has verify commands and they did not pass on that branch.
- **Labels:** the project's `pr_labels`.

`torca ticket show <id>` lists each promote of the ticket as `Promoted <time> by <source> (<mode>): <pull request>`,
where the source of a manual promote is `cli:<user>@<host>`; `--json` has the same under `promotions`.

## Idempotency

Promoting again is safe. A ticket that already has its pull request is `reused` without any call to GitHub. When an
earlier promote stopped half-way, the push of the unchanged branch changes nothing, the open pull request is found by its
branch instead of opened twice, and the `item.promoted` event is recorded once per ticket and branch.

## Exit codes

| Code | When |
|---|---|
| 0 | every ticket was promoted, reused or (with `--dry-run`) checked; skipped ones may be among them |
| 4 | GitHub rejected the token: check it, or replace it with `torca connect github --force` |
| 5 | nothing is promotable: no waiting ticket, only skipped tickets, or a `--project` that does not promote |
| 7 | some tickets failed |

After a rejected token the remaining tickets of that project fail without being tried.
