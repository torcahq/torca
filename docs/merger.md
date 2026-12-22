# The merger

> **Not active in this version.** torca reads and checks the `[merger]` settings and keeps the
> merger's tables in its store, but no step of the Bridge merges, tests or repairs anything yet.
> Turning the merger on changes nothing until a later version adds the step. Do not rely on it.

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
there is no key to turn it off. A project with the merger on therefore needs an integration
branch as its `base_branch`, for example `develop`. Getting the integration branch into production
stays a person's decision.

### Not with the merge gate

The [merge gate](gate.md) and the merger both merge pull requests; a project uses one of them. A
project with `[projects.<name>.merger] enabled = true` and `[projects.<name>.gate] enabled = true`
is refused.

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
| `on_red` | `fix` | after the breaking pull request is found, open a fix ticket |
| `retest_red` | `1` | retries of a red run on the same commit before it counts (0-2) |
| `max_fix_attempts` | `2` | fix tickets per cause before it needs a person (0-5) |
| `on_draft` | `rebuild` | a draft pull request (its verify failed): rebuild its ticket, or `leave` it and only list it |
| `retarget_from` | `[]` | a pull request still aimed at one of these branches is retargeted to the base once |
| `delete_branch` | `true` | delete the head branch after the merge (only branches under `branch_prefix`) |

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
- the merger and the merge gate on for the same project.

## What it keeps

The merger's state is in the Bridge store, so it survives a restart and both the command line and
the web app read it. [Backups](operations.md) keep it, and a restore brings it back.

| Table | One row per | States |
|---|---|---|
| `merger_lanes` | project (its base branch) | `green`, `untested`, `testing`, `red`, `bisecting`, `fixing`, `needs_you`; a `paused` flag beside the state |
| `merger_entries` | pull request | `waiting`, `ready`, `merging`, `merged`, `landed`, `conflict`, `culprit`, `reverted`, `closed`, `held` |
| `merger_runs` | test run | `queued`, `running`, `passed`, `failed`, `flaky`, `lost`, `cancelled` |
| `merger_causes` | thing that broke the base branch | `open`, `bisecting`, `fixing`, `reverting`, `closed`, `needs_you` |

Each table allows only the state changes listed in `torca.merger_model`. Every change of a row is
written together with an event `merger.<what>` (for example `merger.merged`, `merger.red`,
`merger.cause_opened`) in one transaction: a row is never stored without its event. Titles, branch
names and test output come from outside; they are redacted and cut before they are stored (a title
to 300 characters, a test run's output to its last 8 kB).
