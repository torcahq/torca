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
[repos.web.landing]
hold_on_overlap = true                        # false: never hold (the old behaviour)
shared = ["CHANGELOG.md", "changes/*.md"]     # files many tickets append to; never a reason to hold
max_rebuilds = 2                              # see "Acting on a conflict" below
keep_both = []                                # see "Merging the base into a result" below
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
| `github` | `mergeable` from the pass's one read of the open pull requests (below) | none (GitHub does not name them) |
| others | not checked | |

On GitHub, `mergeable` `CONFLICTING` is a conflict. `UNKNOWN` means GitHub has not computed it
yet; the next pass's read tells, never a call of its own. A result whose pull request is not open
is not checked.

What a check leaves behind:

- **Clean**: the event `landing.checked` records the base commit, so the same base is not checked
  again for that result.
- **Conflict**: `landing.checked`, the event `landing.conflict` (`base`, `paths`), the ticket
  comment `CONFLICT: <paths>` (or `CONFLICT: see PR`) once per base commit, and the notice
  `merge_conflict` once per ticket and base commit.
- **Not known yet**: nothing; the next pass checks again.

A check that fails (the forge or git cannot be reached) skips that ticket for the pass; the step
is listed in the pass's `skipped`. What follows a conflict is described in
[Acting on a conflict](#acting-on-a-conflict).

## How often torca asks GitHub

GitHub allows one account about 5,000 calls an hour, and workers need some of them to publish.
So the Bridge does not ask about each waiting ticket. In each reconcile pass it reads **all open
pull requests of a repository once** (per repository and read token; projects on the same
repository share the read), and both the pull request check and the conflict check above answer
from it:

- a ticket whose pull request is in the list is open: no call;
- one that is not was merged or closed: that one pull request is read once, and the ticket moves
  as before (`done`, or `blocked` with a comment);
- a closed pull request that a rebuild superseded is remembered (event `pr.settled`) and costs no
  call until the ticket gets another pull request or the pull request is open again; it is read
  once more after a day, in case it was reopened and merged between two passes. This holds only
  for a ticket that a rebuild or merge run of its own may still replace (see below). A settled
  pull request never hides a ticket without one: that ticket is read once and moves as above;
- a read that failed or is incomplete changes no ticket; the next pass reads again.

The read is one GraphQL query per 100 open pull requests. It costs 1 point a page of the GraphQL
limit, which GitHub counts apart from the REST limit, and it also gives each base branch's
commit and each pull request's `mergeable`. Where GraphQL is refused (some GitHub Enterprise
servers, a token without the right) torca uses `GET /pulls?state=open` with `If-None-Match`; an
answer `304 Not Modified` does not count against the limit. Then the base head is read once per
project, and `mergeable` once per result when the base moved, as before. With 40 tickets in
review in 2 repositories and nothing changing, a pass makes 2 calls.

torca keeps the `x-ratelimit-remaining` and `x-ratelimit-reset` of the last answer. With fewer than
500 calls left it reads the open pull requests of each repository only every 5 minutes, and logs
that once per limit window; with none left it waits for the reset. No ticket changes state and
nothing is marked failed for it. Each pass logs at debug level the calls each publisher made and
what is left (`reconcile: forge calls this pass: ...`).

Publishers other than `github` (`gitea`, `gitlab`, plug-ins) are asked per ticket as before.

## Work that already landed another way

A result can reach the base branch without its own pull request: a batch pull request, a
cherry-pick, a squash. Its own pull request then stays open and conflicts. So before a conflict is
acted on, the detect pass asks whether the work is **already in the base**, with proof only:

1. the head of the result branch is an ancestor of the base; or
2. a pull request that was merged into the base contains the head commit of the result. This is
   the proof for a batch pull request, also when it was squashed or resolved a conflict by hand:
   the forge keeps the link between a commit and the pull requests that contained it; or
3. every file the result changed is identical in the base (a removed file is absent, a renamed one
   has moved). This covers a cherry-pick or a squash of the result alone. It cannot prove a
   result that conflicts because a batch changed the same lines further: such a result is proven
   by 2 or not at all.

| Publisher | How |
|---|---|
| `github` | `GET /compare/{base}...{head}` (`behind` or `identical`); then `GET /commits/{head sha}/pulls`, which must list a pull request with `merged_at` set and `base.ref` equal to the base branch; then the pull request's file list against `GET /contents/{path}?ref={base}` (read token; at most 30 files) |

A title, a commit message or the agent's own words are never proof. A result that landed only in
part, or whose files the base changed again afterwards, is not proven: it is handled as a normal
conflict below. So is any check that cannot answer, and any forge answer of an unexpected shape.

Limits of the proof: a merge or a merged pull request that was later reverted still counts as
landed (proofs 1 and 2). The file comparison on `github` compares blob ids, which do not see a
change of the file mode alone (`chmod`); a result whose files all equal the base cannot conflict
with it, so this does not matter for a conflict.

When it is proven, the event `landing.landed` records the commit, the ticket gets the comment
`Already in the base branch: ...`, and the ticket becomes `done` with the note
`landed elsewhere: <commit>`. No merge run or rebuild is queued, and no `merge_conflict` notice is
sent. The old pull request is closed with the comment "Superseded: its work is already in the base
branch (<commit>)." where the publisher can (`github`);
if it cannot, the ticket is still done. The event is recorded before the state change, so a crash
in between is repaired by the next pass.

A rebuild whose run ends with `no_changes` blocks the ticket. The pass then repeats the check
against the old result's branch, with the same three proofs: proven, the ticket becomes done as
above; not proven, it stays blocked and gets a comment that the work may already be in the base.
`blocked → done` (T17) is allowed for this proof only: a late job report or a command never makes
a blocked ticket done, and a ticket that was requeued or cancelled while the proof was read is left alone. Tickets that come `after` it are free once it is done.
The check tries the branches of all earlier runs of the ticket, newest first (the rebuilt one,
then those of the earlier runs' reports), and stops at the first proof; the comment names the
newest branch and is written once per ticket and branch.

A rebuild can also end with `success` while a person solved the conflict and merged the **old**
pull request meanwhile, so the new pull request repeats work that is in the base. The one proof
here is that the old pull request (named by `landing.rebuild`) is merged into the base branch; a
similar title or an equal diff is none. Then the ticket becomes `done` with
`landed elsewhere: <old pull request>` and the rebuild's pull request is closed with the same
"Superseded" comment, as above. This holds when the old pull request is merged after the rebuild
ended too, as long as the ticket is `in_review` with the rebuild's pull request: the old one is
watched in the pass's open-pull snapshot (`recheck`), so it costs no call while it is open, and
one call (`GET /pulls/<n>`) once it left. An old pull request closed without a merge changes
nothing, and a person who merges the new pull request gets `done` as before.

If the rebuild's pull request has a review (also one of a review bot) or somebody pushed to it (its head is not the commit torca
pushed; `github`: `GET /pulls/<n>` and `GET /pulls/<n>/reviews`), it is not closed: the ticket is
left as it is and gets one comment that names both pull requests. A forge that cannot tell this is
treated the same way.

The outcome that counts is that of the last run that continues the rebuild. A run torca queued by
itself (an `infra_failure` or a decline retried as the next run number) continues it: its report
decided `requeue` and claimed the next run with the claim id `requeue:<job key>` of the run
before. A run started for another reason (a person's `torca ticket requeue`, which intake claims
with a random id) does not; the rebuild is then settled and the ticket left alone.

The event `landing.landed_checked` settles the rebuild, also when its last run ended otherwise
or the ticket moved on. A settled rebuild is not read again, with one exception: settled without
proof while an old pull request was open, it lists those pull requests (`watch`) and is checked
again once one of them is no longer in the pass's open-pull snapshot (no call per ticket). A
merge then proves it; a pull request closed without a merge leaves no proof and settles it for
good. A rebuild whose run has not finished yet costs no tracker call.

A conflict sends a ticket back to `ready` for its rebuild, and a person may still resolve the
conflict and merge the old pull request before the rebuild starts. While the ticket waits (its
last run-changing event is the `landing.rebuild` that names the old pull request, and the rebuild
run is not claimed), the pass watches that pull request in its open-pull snapshot: no call while
it is open, and a snapshot that failed or was cut short never counts as closed. Once it has left
the snapshot, the same proofs are asked once. Proven, the ticket becomes done as above
(`landing.landed`, the comment, `ready → done`, also T17) without the run, and tickets that come
`after` it are free. The change is made in one transaction that compares the ticket with what the
pass read: if intake claimed it meanwhile, the claimed run goes on. Not proven (closed without a
merge), the rebuild goes on as before. Either way the event `landing.ready_checked` settles it
and the pull request is not asked about again. A ticket that a person changed after the rebuild
was queued (cancelled and requeued, requeued with `--reset`, held) is wanted: it is settled and
left alone. Only the torca tickets tracker and publishers with an open-pull snapshot (`github`) are watched.

A person may also merge an *earlier* pull request of the ticket while torca rebuilds it: the
newest result then holds the same change in another form and conflicts. Before such a conflict is
recorded (so before a `merge` run or another rebuild), and while the rebuild waits `ready`, the
pass asks about the pull requests of the ticket's earlier runs, superseded ones included
(LANDED-OLDER-PR). One that the forge says is merged into the project's base branch is the proof:
the ticket is done as above (`landing.landed`, whose `older` names the run, branch and pull
request), and the newest pull request is closed as superseded where the token allows; a
`ready` rebuild does not start. A pull request closed without a merge proves nothing, nor does a
merge into another branch. A rebuild that is running is not stopped: its result is judged by the
same rule.

Only the runs since the last run that torca did not queue by itself count: a rebuild or `merge`
run whose claim follows torca's own requeue with no change by a person in between, or a run its
own report requeued. A ticket a person requeued (or cancelled and requeued) after the merge runs as
they asked, and its result is treated as any other. The check costs no call for a ticket without
a conflict, and none for a pull request still in the pass's open-pull snapshot; one found closed
and not merged into the base is settled for a day (as superseded pull requests are), so a waiting
rebuild does not ask about it every pass. When the forge cannot be read (unreachable, rate limit,
a failed snapshot) nothing is recorded for the ticket and the next pass asks again. Publishers
that can tell a merge (`merged_pull`: `github`) take
part; others keep the behaviour before this change.

Rebuilds that a version before LANDED-RECHECK settled (their event has no `v`) and did not prove
are checked once more with these rules after the upgrade, at most 5 per pass.

## Merging the base into a result

The `merge` runner brings a result branch up to date with its moved base branch without an agent.
It runs as an ordinary job on the result branch (`start_ref` and `push_to` both name it), so it
uses the worker's clone, the project's verify and the publisher's fast-forward push. It spends no
quota: it always reports itself as logged in, reports no usage windows and zero usage. Its only
limit is the project's `timeout_s`.

The job's `runner.options`:

| Option | Means |
|---|---|
| `base` | the branch to merge in; default the job's `repo.base_branch` |
| `keep_both` | the project's `[repos.<p>.landing] keep_both` globs |

The runner fetches the base branch from the clone's `origin` and runs
`git merge --no-edit origin/<base>` with diff3 conflict markers. Then:

- **Clean merge**: the merge commit is the result; outcome `success`.
- **Conflicts it may resolve**: a conflicted file that matches a `keep_both` entry, and whose every
  conflict block is purely additive (the block's base section is empty: both sides only added
  lines at the same place), gets the base side's lines first, then the result's. In `*.py`,
  `*.toml` and `*.json` a non-blank line of the result's side that the base side already added is
  dropped (the same import added twice). In every other file, prose above all, nothing is dropped:
  blank lines and code fences are structure. The merge is then committed; outcome `success`.
- **Any other conflict** (a file outside `keep_both`, a block where both sides changed the same
  lines, a deleted file, a binary file): the merge is aborted and the outcome is `task_failed`
  with the detail `merge_conflict: <paths>` (comma-separated, cut at 2 kB).

After a success the job's verify runs as for any result: a merge that breaks the build is a verify
failure, and with `on_fail = "fail"` nothing is pushed. The result is a merge commit whose first
parent is the old head of the result branch, so the push is a fast-forward and never forced.

```toml
[repos.web.landing]
keep_both = ["CHANGELOG.md", "docs/*.md", "src/app/registry.py"]
```

git's `rerere` is not used: every job works in a fresh clone, so there is no cache of earlier
resolutions for it to reuse. Choosing when a merge job runs is not part of this runner.

## Acting on a conflict

A conflict is never fixed in place by a person or an agent. Each reconcile pass looks at every
`in_review` ticket whose latest `landing.conflict` is newer than the last thing it did about it,
and goes through these steps in order:

1. **Merge run.** The ticket is queued for one run of the [`merge` runner](#merging-the-base-into-a-result)
   on its result branch (`start_ref` and `push_to` both name it); event `landing.merge_queued`.
   The runner is the first `[runners.<name>]` with `type = "merge"`. A merge run never counts as
   an attempt and is never retried as an agent run: whatever it ends with, the result waits in
   review again. A clean or resolved merge ends here: the branch now contains the base.
   A merge run that finds nothing to merge (`no_changes`: the branch already contains the base,
   for instance because a person merged it meanwhile) also ends here: no rebuild, the ticket keeps
   its branch and pull request and stays in review; event `landing.merge_nothing`, so the same
   conflict is not acted on again. The next pass asks for `mergeable` as usual, and a conflict
   against a newer base starts at step 1 again.
2. **Rebuild.** If the merge run fails (`merge_conflict: <paths>`, a verify failure with
   `on_fail = "fail"`, a timeout), or no merge runner is configured, the ticket runs again as a
   normal run on the current base: a new run number, so a new branch and a new pull request.
   Its task text gets a "Previous attempt" section that names the old branch, the conflicting
   paths and the base commit, and tells the agent to reuse the old work
   (`git diff <base>...origin/<old branch>`) and not to push. Events `landing.rebuild` and
   `landing.superseded`, notice `merge_rebuilt`. A merge run that did not get to merge (declined,
   infra failure) is queued again first, at most 3 times per branch and base commit.
3. **Blocked.** After `max_rebuilds` rebuilds of the ticket (default 2; `0` never rebuilds), the
   next failed merge blocks it with the note `merge_conflict: <paths>`, a ticket comment and the
   notice `blocked`; event `landing.blocked`. Only rebuilds since the last block count: after
   `torca ticket requeue`, the ticket's next conflict gets a merge run and up to `max_rebuilds`
   rebuilds again, and the old block is not applied to the new run.

The overrides of the merge run and the rebuild's text apply to that one run only: the ticket's own
settings are not changed, and the run after it uses them again.

The old pull request is superseded, not abandoned: once the rebuild's pull request is linked to
the ticket, the `github` publisher closes the old one with the comment "Superseded by <new pull
request>." (write token); the old branch is kept. A superseded pull request that is closed does
not block a ticket while a replacement can still come for *that* ticket: a rebuild or merge run of
the ticket that is queued and not claimed yet, or a rebuild that just ended and whose landed check
(`landing.landed_checked`) has not run. A ticket that is `in_review`, still points at the closed
pull request and has none of these goes to `blocked`, as for a pull request that was not
superseded, with a note that the pull request was closed after a rebuild replaced it and the next
steps (`torca ticket requeue <id>`, `torca ticket cancel <id>`). This also catches a fix ticket
whose `push_to` is the branch of another ticket's pull request, which that other ticket replaced.
A merged superseded pull request still makes the ticket `done`.

`torca ticket cancel` also cancels an `in_review` ticket (T13). It changes the ticket only: the
pull request and its branch stay as they are, and the command says so. A later merge or close of
that pull request leaves the cancelled ticket as it is.

A `blocked` ticket can be cancelled the same way (T13), so a queue with a blocked ticket that
nobody wants to finish can close (a queue closes only when all its tickets are done or cancelled).
The pull request, if there is one, and its branch stay, and the command says so. Cancelling does
not start a run. A cancelled ticket still counts as not done for the tickets that wait for it.
`torca ticket requeue` makes it `ready` again, with its failure counts as they were.

```toml
[runners.merge]
type = "merge"

[repos.web.landing]
auto_resolve = true    # false: only detect and report conflicts
max_rebuilds = 2
```
