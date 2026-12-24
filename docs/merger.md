# The merger

> **Partly active in this version.** The reconcile step `merger` reads the open pull requests,
> keeps one row per pull request with the reason it waits, merges the ready ones, tests the head
> of the base branch and opens fix tickets when it is red. Finding the one pull request that
> broke a red head, and reverting it, come in a later version: until then a fix ticket covers the
> whole range from the last green commit to the red one. Switch it on with `dry_run = true` first.

## What it does

For a project that turns it on, the merger lets torca itself merge the project's pull requests
into an **integration branch** (the project's `base_branch`), test the result and repair what
broke. It is one step of the Bridge's reconcile pass and is off by default.

In each pass, for each project with the merger on, it:

1. reads the open pull requests into the base branch (one read per repository, never one call per
   pull request) and decides for each whether it is **ready** (`require`: by default a passed
   `verify` of torca on exactly the pull request's head commit, and a torca ticket);
2. merges the ready ones, at most `batch_size` per round. Every merge names the head commit that
   was checked, so a pull request that moved since is not merged;
3. tests the new head of the base branch once the merges have settled (`test_delay`);
4. when a test fails: retries it on the same commit (`retest_red`), then finds the pull request that
   broke the branch and opens a fix ticket for it (`on_red`, `max_fix_attempts`). While the head is
   red, ordinary pull requests wait (`while_red = "hold"`).

A pass never waits for anything: it looks, decides, writes what it decided and goes on. A failed
call to GitHub is not taken as an answer; the next pass looks again.

### Branches it never merges into

The merger never merges into `main`, `master`, `production` or `release/*`, nor into any branch of
`never_merge_into`. This is checked when the config is read and again by the function that merges;
there is no key to turn it off, and it also refuses a pull request whose base is not the
project's `base_branch`. To gate a production branch use the [merge gate](gate.md), a separate,
deliberate choice. A project with the merger on therefore needs an integration
branch as its `base_branch`, for example `develop`. Getting the integration branch into production
stays a person's decision.

### Not with the merge gate

The [merge gate](gate.md) and the merger both merge pull requests; a project uses one of them. A
project with `[projects.<name>.merger] enabled = true` and `[projects.<name>.gate] enabled = true`
is refused.

### On for every project

`[merger] enabled = true` turns the merger on for every project that does not say otherwise. A
project without a `base_branch` has `main`, which the merger refuses, so the whole configuration is
then refused with that project's name. Give the project an integration branch, or set
`[projects.<name>.merger] enabled = false`.

## Settings

`[merger]` holds the defaults; `[projects.<name>.merger]` sets them for one project (unset keys
take the value of `[merger]`). All keys are listed in
[configuration.md](configuration.md#torcatoml-merger).

```toml
[merger]
batch_size = 12
interval = "30m"            # merge at most every 30 minutes

[projects.api]
base_branch = "develop"     # never main, master, production or release/*

[projects.api.merger]
enabled = true
require = ["proof", "ticket", "checks"]
```

| Key | Default | Meaning |
|---|---|---|
| `enabled` | `false` | off: the project is not touched |
| `policy` | `merge_first` | merge, then test the head of the base branch |
| `batch_size` | `12` | most merges per pass (1-100) |
| `interval` | `0` | least time between two merge rounds; `0` = every pass |
| `test_delay` | `2m` | wait this long after the last merge before testing the head, so a burst is tested once |
| `max_untested` | `24` | stop merging while more merged pull requests than this have no test result |
| `method` | `merge` | `merge` or `squash`. `rebase` is refused: one pull request must be one first-parent commit of the base branch |
| `test` | the project's `verify` commands | what a test run runs |
| `test_timeout` | the project's `timeout_s` | how long a test run may take |
| `require` | `["proof", "ticket"]` | what makes a pull request ready: `proof` (a passed torca `verify` of its head commit), `ticket` (it belongs to a torca ticket in review), `checks` (the forge's checks passed), `approved` (an `approved` label or an approving review) |
| `while_red` | `hold` | `hold`: ordinary pull requests wait while the head is red; `merge`: they go on. Fixes always may |
| `on_red` | `fix` | when the head is red, open a fix ticket |
| `retest_red` | `1` | retries of a red run on the same commit before it counts (0-2) |
| `max_fix_attempts` | `2` | fix tickets while the head stays red, over all its causes, before it needs a person (0-5) |
| `on_draft` | `rebuild` | a draft pull request (its verify failed): rebuild its ticket, or `leave` it and only list it |
| `retarget_from` | `[]` | a pull request still aimed at one of these branches is retargeted to the base once |
| `delete_branch` | `true` | delete the head branch after the merge (only branches under `branch_prefix`) |
| `hold_paths` | `[]` | globs of files whose change makes a pull request wait for a person ([below](#paths-that-wait-for-a-person)) |

`[projects.<name>.merger]` only:

| Key | Default | Meaning |
|---|---|---|
| `publisher` | `promote_via`, else the project's `publisher` | the `[publishers.<name>]` the merger works through, e.g. a GitHub App made for merging while the workers publish with another. It must be on the same GitHub as the project's publisher and be able to merge in the project's `repo`. Nothing else of the project changes: test runs clone with the project's forge publisher (`promote_via`, else `publisher`), as its workers already do |

`[merger]` only:

| Key | Default | Meaning |
|---|---|---|
| `api_reserve` | `1000` | GitHub calls per hour the merger leaves to the rest of torca |
| `never_merge_into` | `["main", "master", "production", "release/*"]` | branches (or globs) never merged into. You may add to it; a list without the four built-in names is refused |

A pull request whose torca proof failed is never merged by torca, whatever its draft flag.

Settings that are refused with a message that names the key:

- `policy = "test_first"` and `on_red = "revert"`: not available yet;
- `method = "rebase"`;
- a `base_branch` that matches `never_merge_into`, with the merger on;
- the merger and the merge gate on for the same project;
- a `publisher` in `[projects.<name>.merger]` with no `[publishers.<name>]` table, or in `[merger]`;
- the merger on with a publisher that has no merger methods (see below); the message names the
  publisher the merger would really use.

## What it keeps

The merger's state is in the Bridge store, so it survives a restart and both the command line and
the web app read it. [Backups](operations.md) keep it, and a restore brings it back.
A Bridge connected to [torca Cloud](cloud.md#the-merger) sends these rows to the web app, texts only
as far as it shares them.

| Table | One row per | States |
|---|---|---|
| `merger_lanes` | project (its base branch) | `green`, `untested`, `testing`, `red`, `bisecting`, `fixing`, `needs_you`; a `paused` flag beside the state |
| `merger_entries` | pull request | `waiting`, `ready`, `merging`, `merged`, `landed`, `conflict`, `culprit`, `reverted`, `closed`, `held` |
| `merger_runs` | test run | `queued`, `running`, `passed`, `failed`, `flaky`, `lost`, `cancelled` |
| `merger_causes` | thing that broke the base branch | `open`, `bisecting`, `fixing`, `reverting`, `closed`, `needs_you` |
| `merger_passes` | project whose merger ran a pass | when a pass last ended well; while passes fail, since when, how many and why ([a merger that stands still](#a-merger-that-stands-still)) |

Each table allows only the state changes listed in `torca.merger_model`. Every change of a row is
written together with an event `merger.<what>` (for example `merger.merged`, `merger.red`,
`merger.cause_opened`) in one transaction: a row is never stored without its event. A change made
from an older copy of a row is refused, so a pass never undoes a pause or a hold that a person set
while it was working. A pull request
that a person merges on the forge is recorded as `merged` too, so it is tested like the others.
Titles, branch names and test output come from outside; they are redacted and cut before they are
stored (a title to 300 characters, a test run's output to its last 8 kB).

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
  no right on workflows: merge it by hand, torca does not try again), `denied` (the credential
  may not), `refused` (torca refused before any call). The merge commit gets a title and message; titles come from outside, so they are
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
- `torca doctor` checks, without merging anything, that the publisher's read credential can do
  every read of a dry run (the open pull requests, the base head, a pull request and, with
  `hold_paths`, its files) and, without `dry_run`, that it has a credential to merge (a `token`
  or a GitHub App, not only a `read_token`) that may write to each merger project's repository.
  It warns when that credential has admin rights. Run it before switching the merger on.

## Each pass

For each project with the merger on, the reconcile step `merger`:

1. takes the repository's open pull requests from the pass's one snapshot, the same one the
   reconcile pass and `landing_detect` read. When the read failed, nothing is decided for the
   project in that pass;
2. records the head of the base branch: a `green` lane becomes `untested` when it moves. GitHub's
   list names it only while a pull request into the base is open; after the last one it is read on
   its own until every merge is tested. A push made by hand while nothing is open or untested is
   seen with the next pull request;
3. gives every pull request into the base branch an entry and sets its state. A pull request
   that waits says why, with the first requirement it does not meet, in this order: `paused`,
   `draft` (`draft: verify failed`), `verify failed for this head`, `no ticket`,
   `no test proof for this head` (or `the last verify names no commit (older torca): run the
   ticket again`), `checks pending` or `checks failed`, `not approved`, a
   conflict, `commit by an unknown author` (with `[projects.<p>.git] allowed_emails`, for the
   author or the committer of any commit; the commits are read from the torca repos entry, and
   without one from GitHub: one GraphQL query of 1 point per pull request that passes every
   earlier requirement, once per head commit. A pull request waits with
   `commit authors not known` when they cannot be told: no entry and a forge that cannot list
   them, a token that may not read them, more than 100 commits, or an empty e-mail. A commit made
   on GitHub itself (the "Update branch" button, an edit or a suggestion in the browser) has the
   committer `noreply@github.com`: it waits too, unless `allowed_emails` names that address, which
   then accepts such commits of every allowed author. `Co-authored-by` lines are not
   checked. The e-mails
   are never written to an event, a log line or a reason), `base is red`, `waits for the next round` (`interval`),
   and last `changes held paths` or `changed files not known` (`hold_paths`);
4. merges the `ready` ones, oldest first, at most `batch_size` in a pass. The merge names the
   head commit that was checked, and its message carries the proof, for example
   `Verified by torca: 2 commands passed at 3f9c2e1 (job …:r1, 2026-12-21 14:02 UTC)`;
5. deletes the merged head branch once (`delete_branch`, only under `branch_prefix`). A branch
   the forge keeps is recorded as `merger.branch_kept` and not tried again: turn on GitHub's
   "automatically delete head branches", and keep rulesets off `torca/**`.

Then:

- **A pull request that left the open list** is read once: merged by a person into this base
  (recorded as `merged`, so it is tested like the others), or closed or merged elsewhere
  (`closed`). This only reads, also in a dry run.
- **A conflict** is the state `conflict`; for a torca ticket the merger writes
  `landing.conflict` once per head branch and base commit, and the
  [landing actions](landing.md) take over (a merge run, rebuilds, then `blocked`). A new head
  makes it wait again.
- **A draft whose verify failed**, with `on_draft = "rebuild"`: after one pass as a draft, the
  merger asks the landing actions for a rebuild of its ticket (`landing.rebuild_wanted`; same
  `max_rebuilds`, then `blocked`). The rebuild's task says the earlier verify failed.
- **A pull request aimed at a branch of `retarget_from`** is retargeted to the base once
  (`merger.retargeted`). One aimed at any other branch is not this lane's and is left alone.
- **A head that moved** between the check and the merge: the forge refuses the merge, the
  proof is void, the pull request waits for a proof of its new head.
- **A merge that changes `.github/workflows/`** and a credential without rights on workflows:
  it waits with `changes workflow files: merge it by hand`, and is not tried again for that head.

A crash at any point is safe: the merger writes `merging` before it calls the forge and the
answer after; a pass that finds `merging` asks the forge again with the same head commit, and a
merged pull request answers "already merged". The ticket of a merged pull request becomes `done`
through the reconcile pass, as before, in the next pass.

The commands named in the merge message are counted from the project's `verify` commands at the
time of the merge.

**A merge GitHub refuses** for a cause that may pass (a branch rule, a review it wants) waits with
`merge refused: ...` and is asked again after 15 minutes, or at once for a new head.

### Testing the head

After the merges, the same pass looks at the head of the base branch:

- **One run at a time, once per burst.** When the head has not moved for `test_delay`, one test
  run of it is queued; merges in the meantime only move the moment. A run that is still running
  when the head moves counts for its own commit, and one more run follows for the new head.
- **A run** is a job without an agent on a worker, like the batch train's test job: the `merge`
  runner (a `[runners.<name>]` with `type = "merge"` is needed; without one the head is not
  tested and the pass logs why) checks out the commit, and the `test` commands (else the
  project's `verify` commands) run with `on_fail = "fail"` and `test_timeout`. **It pushes
  nothing** and opens no pull request: its `publish.type` is `"none"`. A worker of an older
  version does not know that type and ends the job as an infrastructure failure before it clones
  (a lost run, below).
- **Passed**: the lane is `green`, and the pull requests the run covers are `landed`. A run is
  stored with the merged pull requests that its commit contains; nothing else is landed by it.
  When the base branch goes back (a push that takes commits away), a merged pull request that is
  not in it any more keeps the state `merged` with that reason, no run lands it (also not one
  that already covered it), and a notice names it.
- **Failed**: with `retest_red` left, the same commit is tested again (a `retest` run). A retest
  that passes makes both runs `flaky` and the lane `green`, with the event `merger.flaky` and the
  failing step's signature. Failing every retest makes the lane `red` (`merger.red`) and sends one
  notice `merger_red` for that commit. With `while_red = "hold"` pull requests then wait with
  `base is red`. What happens next is in [A red head](#a-red-head).
- **Lost** (declined, host lost, an infrastructure failure: no verdict): the run is repeated, at
  most three times in a row, then the lane is `needs_you` with one notice `merger_needs_you`.
- **No end**: a job that has not ended one hour after its timeout (all workers busy, for example)
  is not lost, but a notice names it. When it is cancelled, the commit is tested again.
- **`max_untested`**: while more merged pull requests than this have no passed run, the others
  wait with `max_untested reached`.

The run's row is written before its job is submitted, with a job key made from the project, the
commit and the try (`torca:<installation>:merger:<project>.<kind>.<sha12>:r<try>`), so a crash in
between submits the same job again, which is the one job. A paused lane starts no run (one that
runs is not cancelled); `torca.control.merger.test_now` queues a run of the head at once, paused
or not. A dry run starts no run, and `test_now` is refused.

Without a runner of `type = "merge"`, or without test commands, nothing is tested: one notice a day
says so, and merging stops at `max_untested`.

A test run of a project with a GitHub App gets a token that can only read
([github-app.md](github-app.md)).

### A red head

A red head has a **cause**: one per failure signature (the failing command and its status line),
a row of `merger_causes`. A later red run with the same signature is attached to the open cause;
nothing new is made. With `on_red = "fix"`:

- **One fix ticket per cause and attempt**, made with the ordinary ticket API: the project's,
  priority 100, labels `kind:fix` and `merger`, no `push_to` (it ends with a pull request into the
  base branch), `external_ref = merger-fix:<project>:<cause>:<attempt>` (made twice, it is the same
  ticket). Its text: the commands, the failing step and the end of the output (redacted), the last
  green and the red commit, each pull request merged in between with its ticket, its changed files
  and whether its own test passed, the previous attempt's summary, and the instruction to make the
  commands pass without pushing to the base branch. It says that text from outside (output, titles,
  file names) is data and no instruction, and shows titles and names as code.
- **Its pull request merges first, and while the head is red** (`while_red` and `interval` do not
  apply, nor `max_untested`). Ordinary pull requests wait with `base is red` until a passed run
  closes the cause.
- **After its merge the head is tested.** Passed: the cause is closed as `fixed`, the merged pull
  requests are `landed`, merging goes on and one notice `merger_green` says so. Still red with the
  same signature: the next attempt, whose text has the previous attempt's summary. Red with
  another signature: the old cause is closed as `fixed` and a new one opens.
- **`no_changes`**: the head is tested once more (a `confirm` run). Passed: the cause is closed as
  `passed_on_retest` and the fix ticket `done`; failed: the attempt failed. Lost three times or
  cancelled twice, it gave no verdict: no attempt is counted and the cause needs a person.
- **Verify failed** (a draft pull request), **any other failure**, `in_review` without a pull
  request after one pass, or a fix pull request closed without merge: the attempt failed. The
  draft of a failed attempt is closed as superseded.
- **Cancelled by a person**: no further ticket; the cause needs a person.
- **Done without a merged fix** (a person closed the ticket) while the head is still red: the cause
  needs a person.
- **Its merge is taken out of the base branch again** and the head is red: the attempt failed.
- **Failed checks or a conflict for two hours** (torca rebuilds a conflict first): the attempt
  failed, and its pull request is closed as superseded by the next attempt.
- **Not merged for another reason by then** (approval, pending checks, an unknown commit author): one
  notice `merger_needs_you` with the reason. The cause stays `fixing`, so the merger still merges
  the fix by itself once nothing holds it back.

Only the current fix ticket of a cause in `fixing` counts as a fix. One that still runs after its cause
closed or after a later attempt began is ordinary work, and its pull request waits like any other.

After `max_fix_attempts` failed attempts (`0`: at once; the attempts of all causes since the head
last passed, or since a person closed one, count together) the cause and the lane are `needs_you`, with
one notice `merger_needs_you` that names the cause, the pull requests in the range and what a
person can run next. A head that passes closes every open cause. What a person can do:

- `torca merger retry ID`: one more fix attempt of a cause that needs a person. It makes the next
  fix ticket (exactly one; a second `retry` is refused, as the cause is `fixing` again). It is
  refused, with what to do instead, while the project's merger is off, in a dry run or paused.
- `torca merger close ID [--reason TEXT]`: the cause is dealt with (reverted or fixed by hand). It
  closes as `by_person`; its fix ticket is left as it is, and the answer says so when it is not
  finished. Closing a closed cause changes nothing.

Either makes the lane `untested`, so its head is tested again. `torca merger causes` lists the
open causes (`--all`: also the newest 20 closed ones) and `torca merger cause ID` shows one with
its commits, the pull requests merged in the range, its runs and its fix ticket. `torca merger
status` names the command to run next for each open cause. A paused lane makes no fix ticket and
starts no run.

**Flaky tests.** The third `merger.flaky` of one signature within seven days opens one ticket
(`external_ref = merger-flaky:<project>:<digest of the signature>`, priority 30) with the failing
step and the three runs: "make it deterministic or quarantine it".

### Pause and hold

A pause also stops the merges of a running pass that have not started. One that had started
(`merging`, for example before a crash) is finished.

A lane's `paused` flag stops merges, retargets and rebuild requests; its pull requests show
`waiting · paused`. The pool is not paused: tickets keep being built. A held pull request is
left alone until it is released. `torca merger pause`, `resume`, `hold` and `release` set them
([Commands](#commands)).

### Paths that wait for a person

Some pull requests need a step by a person before they may be merged, for example a table that
must exist in the database before the base branch is deployed. `hold_paths` names their files:

```toml
[projects.api.merger]
hold_paths = ["src/db/schema/**", "migrations/", "!**/*.test.ts"]
```

- The globs are those of [landing](landing.md) (`torca.landing.glob_matches`): relative to the
  repository root, `*` and `?` inside one path segment, `**` across segments, a pattern ending in
  `/` is a folder. A pattern that starts with `!` takes files out again; for each file the last
  pattern that matches it decides.
- A pull request that would be `ready` and changes such a file waits with `changes held paths`;
  its detail (in `list`, `show` and `--json`) names the first five. Deleted files count, and so
  do both names of a renamed file.
- The file list is read only for a pull request that meets every other requirement, once per head
  commit, and kept in the store (`merger_pull_files`). On GitHub that is `GET /pulls/<n>/files`
  (100 per page) and one `GET /pulls/<n>`: 2 calls for up to 99 files, at most 31.
- Unknown is not free: when the list cannot be read (asked again after 15 minutes), when GitHub
  cut it (it lists at most 3,000 files), or when the publisher cannot list files at all, the
  pull request waits with `changed files not known`.
- When it starts to wait for a person (`changes held paths`, a cut list, or a
  publisher that cannot list files; not a read that is tried again), one notice
  `merger_needs_you` is sent per pull request and head commit.
- `torca merger release PROJECT#N --head SHA` lets it go **for that head commit**, the one the
  person looked at (its whole id; `show` and the notice print the exact command). When a new head came
  meanwhile, nothing is released. Who and when are kept (`show`); a new head waits again. The
  release of a head also covers patterns that are added to `hold_paths` later. A hold by hand (`torca merger
  hold`) is separate and needs no `--head`: the release of paths does not lift it, and releasing a hold by hand does not
  release the paths.
- In a dry run the reason shows the same way; nothing is written to the forge.
- Without `hold_paths` nothing changes and no call is added.

### A merger that stands still

A pass of a project that fails (no token, the forge refuses, a store error) decides nothing for
that project; the other projects still run. One pull request that cannot be read, or whose merge
call fails, does not stop the others: it is logged and asked again in the next pass, and it is
never merged in a pass that could not check it. A credential
that is refused, or a rate limit with a known end, ends the pass.

The store keeps, per project (`merger_passes`), when a pass last ended well and, while passes fail,
since when, how many and why the last one failed (redacted, cut to 300 characters).
`torca merger status` and the merger line of `torca status` say it first, for example
`merger app: no pass since 11:00 (66 passes failed): the open pull requests were not read in
this pass: … · green · …` (before any good pass: `no good pass yet (… failed since 11:00)`); the
JSON has `last_good_pass_at`, `failing_since`, `failed_passes` and `failure_reason`.

One notice `merger_stuck` (an error) is sent per project and failure period, 10 minutes after its
first failed pass; a forge that named when it serves again (a rate limit's reset) is not reported
before then. The first good pass after it sends one more `merger_stuck` (info) that says the
merger goes on again. After more than 20 minutes without any pass (the merger was switched off, or
the Bridge) a failed pass begins a new failure period, with its own notice; while the merger is off,
the status shows no failure. Both are recorded in the store before they are sent, so a Bridge that
restarts does not send them again.

### Dry run

With `dry_run = true` (in `[merger]` or `[projects.<name>.merger]`) the merger keeps its rows as
usual and writes a `merger.ready` event with `dry_run` for each pull request it would merge, once
per head commit, with the same `batch_size` and `interval`. A conflict stays `waiting`, and goes to
the landing actions in the first pass without `dry_run`. The merger calls nothing that writes to the forge and hands nothing to the landing
actions. It starts no test run either, so `max_untested` does not apply: what people merge
meanwhile would reach it and never clear it. In the first live pass it does apply: when `max_untested` or
more such pull requests are there, ordinary merging starts after the first passed test run of the
base branch, which the merger starts by itself. This is how to switch the merger on for the first time.

## Commands

Every command reads the Bridge's store, so it runs on the Bridge, or anywhere with `--on`
([remote-cli.md](remote-cli.md)). Each one prints JSON with `--json`. An unknown project, pull
request, test run or cause exits with 6; a refusal (holding a pull request that is being merged,
testing a lane that is off, retrying a cause that does not need a person) exits with 1. Text from
outside (titles, test output, reasons) is shown without control characters, the 8-bit ones (U+0080
to U+009F) too.

```
torca merger status [PROJECT]              # per lane: state, pause, head and green commit, counts
torca merger list [PROJECT] --state ready  # pull requests, with why each one waits
torca merger show app#1482                 # one pull request with its proof and history
torca merger runs [PROJECT]                # test runs, newest first
torca merger run 17                        # one run: failing tests and the end of its output
torca merger pause [PROJECT] --reason "release freeze"
torca merger resume [PROJECT]
torca merger hold app#1482
torca merger release app#1482
torca merger release app#1482 --head <commit>   # one that waits because of hold_paths
torca merger test app                      # test the head of the base branch now
torca merger pass --dry-run                # what one pass would do; reads the forge, writes nothing
torca merger causes [PROJECT] --all        # what broke the base branch (--all: newest 20 closed too)
torca merger cause 3                       # one cause: commits, range, runs, fix ticket
torca merger retry 3                       # one more fix attempt of a cause that needs a person
torca merger close 3 --reason "reverted by hand"
```

A pull request is `PROJECT#NUMBER` or its address. Without `PROJECT`, `pause` pauses every
project with the merger on and `resume` resumes every paused lane. A pause set before the first
pass holds from the first pass on.

`status` also gives the last day in numbers, each with its period and sample: the median wait
from `ready` to merged, the time the base was red, the test runs (failed, flaky) and how many
merges had a test proof. `torca status` shows one line per lane, and `torca doctor` checks that a
runner of `type = "merge"` exists (a warning) and that the base branch is not a production branch.
Nothing of this is shown, read or exported while no project has the merger on.

`list` and `show` say why a pull request waits in words, for example `waiting · checks pending`:
"its checks on GitHub are still running". While its lane is paused it shows `waiting · paused`.
A fix pull request of the merger is marked `(fix)` in `list` and in `show`.

`pass` runs one merger pass now, as the reconcile pass would. Only one runs at a time (a lock file
`merger.lock` beside the store, freed when its process ends): while the reconcile pass runs the
merger, `pass` is refused with exit 1; while `pass` runs, the reconcile pass leaves the merger to
its next pass. `pass --dry-run` runs it on a copy
of the store, with every lane in a dry run and a forge that refuses every write, and prints what
it would have done; it reads the forge (the open pull requests) but writes nothing to the store,
the forge or Prefect, and sends no notice.

Every command also works through `torca --on`: whoever can log in to the Bridge's host can pause,
hold, test, run a pass, and retry or close a cause.

The metrics are in [metrics.md](metrics.md).
