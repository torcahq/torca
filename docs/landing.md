# Landing results

## Declaring the files a ticket touches

A ticket can say which files it will change, in `touches`. Tickets that edit the same files often
conflict when the second result lands, so this is where a person or a planning agent tells torca
about it.

```sh
torca ticket add "Add CSV export" --repo app --touches src/app/export.py --touches 'docs/*.md'
```

In a [story file](writing-tickets.md), and in a line of `torca ticket add --json -`, it is a list:

```yaml
touches:
  - src/app/export.py
  - src/app/formats/
```

Each entry is a path relative to the repository root:

| Entry | Means |
|---|---|
| `src/app/export.py` | a file |
| `src/app/formats/` | a folder (ends in `/`) |
| `docs/*.md` | a glob with `*` or `**` |

A leading `./` is removed. An empty entry, an absolute path and a path with `..` are refused. A
ticket has at most 50 entries.

`touches` is a hint used to avoid conflicts, not a limit on what the agent may edit. It is optional,
and torca does not check it against what a run really changes. A ticket with `touches` can be
[held back](#holding-tickets-that-change-the-same-files). `torca ticket show` prints it.

## Holding tickets that change the same files

An intake pass does not start a ticket whose `touches` overlap the files of another ticket of the
same repository that is still in flight (`claimed`, `running`, `in_review` or `retry`). For an
in-flight ticket, its files are its `touches` together with the files its latest run really
changed. Within one pass, the first ticket in priority order starts and a later one that overlaps
it waits. The ticket waits with the reason `overlaps ticket <id>: <path>`, which `torca status`
and `torca ticket show` print, and starts in a later pass once the other ticket is merged (`done`)
or closed.

A ticket without `touches` is never held. Tickets of different repositories never overlap.

Two entries overlap when they are equal, when one is a folder (`src/app/`) the other lies in, or
when a glob matches the other entry. Two globs overlap when either matches the other's literal part
before its first wildcard: `src/**` overlaps `src/app/*.py`, but `src/*.py` does not overlap
`src/*.md`. `*` and `?` stay within one folder; `**` crosses folders.

```toml
[projects.web.landing]
hold_on_overlap = true                        # false: never hold (the old behaviour)
shared = ["CHANGELOG.md", "changes/*.md"]     # files many tickets append to; never a reason to hold
max_rebuilds = 2                              # used by later landing steps
keep_both = []                                # used by later landing steps
```

Entries inside a `shared` entry (equal to it, in a shared folder, or matched by a shared glob) are
left out on both sides before overlap is checked.

## Detecting conflicts with the base branch

A result waits in review (`in_review`) until it is merged. While it waits, the project's base branch
moves on, and the result may stop merging cleanly. Each reconcile pass checks this, so torca notices
within one pass after the base moves; nothing is pushed and no write token is used.

For every `in_review` ticket with a result branch, the pass reads the head of its project's base
branch once. When that commit differs from the one the ticket was last checked against, it asks
whether the result still merges:

| Publisher | How | Paths |
|---|---|---|
| `repos` | `git merge-tree --write-tree` in the torca repos entry, after the base branch is fetched | the conflicted files |
| `github` | one `GET /repos/{owner}/{repo}/pulls/{n}` with the `read_token` | none (GitHub does not name them) |
| others | not checked | |

On GitHub, `mergeable: false` or `mergeable_state: "dirty"` is a conflict. `mergeable: null` means
GitHub has not computed it yet; the next pass asks again. The `repos` check needs git 2.38 or newer:
with an older git the check is skipped, with one warning per pass.

What a check leaves behind:

- **Clean**: the event `landing.checked` records the base commit, so the same base is not checked
  again for that result.
- **Conflict**: `landing.checked`, the event `landing.conflict` (`base`, `paths`), the ticket
  comment `CONFLICT: <paths>` (or `CONFLICT: see PR`) once per base commit, and the notice
  `merge_conflict` once per ticket and base commit.
- **Not known yet**: nothing; the next pass checks again.

A check that fails (the forge or git cannot be reached) skips that ticket for the pass; the step
is listed in the pass's `skipped`. Acting on a conflict (rebuilding the result) is not done here.
