# torca repos: the code store on the Bridge

From Release 1.1, workers can deliver results without a forge token. Each worker pushes its result branch into a git
repository on the Bridge, and the Bridge later promotes that branch to the forge (GitHub, for example) with its own
token. The set of these repositories is **torca repos**, the code store; one repository in it is an **entry**.

The store is a library inside torca (`torca.codestore`). The commands and configuration that use it are described
with them.

## Layout

```text
<root>/
  .torca-askpass.sh      # GIT_ASKPASS helper (mode 0700); holds no secret
  .torca-git.log         # redacted output of every git command the store runs
  app.git/               # one bare repository per entry
    torca-entry.json     # {"installation": …, "name": "app", "branch_prefix": "torca"}
    hooks/pre-receive    # written by torca, rewritten on every update of the entry
    refs/heads/main      # the base branch, refreshed from origin
    refs/heads/torca/…   # result branches pushed by workers
```

An entry name starts with a letter or digit and holds only letters, digits, `.`, `_` and `-` (so never `..` or a
`/`). `remote.origin.url` is the forge repository, for example `https://github.com/example-org/app.git`.

## What a push into an entry may do

Each entry refuses, for every push:

- a ref outside `refs/heads/<branch_prefix>/` (`torca/` by default): no base branch, other branch or tag;
- a delete of any ref (`receive.denyDeletes` and the hook);
- a non-fast-forward update (`receive.denyNonFastForwards`).

So a worker can create a result branch and add commits to it, and nothing else. The hook prints a one-line reason
on stderr, which the pushing worker sees. `core.logAllRefUpdates` keeps a reflog of every branch, and the entry's
`core.hooksPath` points at its own `hooks/` folder, so a global `core.hooksPath` of the Bridge user cannot switch the
hook off.

## Refreshing the base branch never prunes

The base branch is fetched from origin with exactly one refspec, `+refs/heads/<base>:refs/heads/<base>`, and
`--no-prune --no-tags`. The store never uses `--mirror`, `--prune` or a wildcard refspec: result branches exist only
in the store, and a fetch that mirrored origin would delete them. A force-push of the base branch on the forge is
followed; a branch deleted on the forge stays in the entry.

## Refreshing before intake submits

Each intake pass refreshes the base branch of every project whose publisher has `type = "repos"` and that has a
ticket about to start, at most once per project and pass. It creates the entry if it is missing, then fetches the
base branch as described above. The fetch uses the `read_token` (else `token`) of the project's `promote_via`
publisher, or with `auth = "app"` a GitHub App installation token for the repository
([github-app.md](github-app.md)), or the Bridge user's own git set-up when there is none.

If the fetch fails but the entry already has the base branch, intake logs a warning and the jobs start from that
older base. If the entry has no base branch, the project's tickets stay `ready` with the reason `code store: …` and
are tried again in the next pass. Tickets of other projects are not affected. A dry run (`torca intake --dry-run`)
fetches nothing.

## Tokens

Without a token, git uses the Bridge user's own set-up (SSH keys, credential helper). With a token, the token is
handed to git only as `TORCA_GIT_TOKEN` in the environment of that one fetch or push, read by `.torca-askpass.sh`;
stored credential helpers are switched off for that command (`-c credential.helper=`). The token is never in a
command line, a file or the git configuration, and error messages are redacted. URLs with a password in them are
refused.

## Promoting a result branch

Promotion pushes exactly `refs/heads/<branch>:refs/heads/<branch>` from the entry to the forge: no force, no tags, no
other branch, and only branches under the result prefix.

## Building a batch branch

Several finished tickets can reach the forge as one pull request. `torca.codestore_batch.build_batch` builds the branch
for such a batch in the entry: it starts from the base branch and merges each result branch in the given order with
`git merge --no-ff -m "torca: ticket <id>"`.

- The merges run in a temporary worktree under `<entry>/torca-tmp/`, which is always removed. The base branch and
  the result branches are only read.
- The result is `refs/heads/<prefix>/batch/<name>` (`torca/batch/<name>` with the default prefix). It is written with
  a compare-and-swap `git update-ref`, and only when the merged tree differs from the one it already points at, so
  rebuilding an unchanged batch leaves it alone.
- On the first conflict the merge is aborted, the ticket and the conflicting files are reported, and no ref is
  written.
- A batch name is 1 to 64 letters, digits, `.`, `_` or `-`, starting with a letter or digit. Every branch must be a
  result branch under the entry's prefix (not a batch branch).
- Merge commits are made as `torca <torca@localhost>`; the Bridge user's global git configuration is not read.

## How a worker runs a `repos` job

When a JobSpec's `publish.type` is `"repos"`, the worker builds the `repos` publisher from `host.toml` `[repos]`
(`ssh_key`, `ssh_command`) and resolves no token, so a worker needs no `[secrets]` for it. The job clones from
`file://<repo.local_path>` when that folder holds a `torca-entry.json` naming this installation (the worker runs on the
Bridge machine), and from `repo.url` over SSH otherwise; the chosen source is logged. `allowed_repos` is always
checked against `repo.url`. The result branch is pushed back to the same place. `GIT_SSH_COMMAND` is given to git only,
never to the agent. A JobSpec without `publish.type` (from an older Bridge) keeps the earlier rule: the publisher named
`fake` is the test publisher, any other is `github`.

## Commands on the Bridge

A project is in torca repos when its publisher has `type = "repos"`; its entry has the project's name.

```sh
torca repos list               # one row per project: entry, origin, base commit, result branches
torca repos fetch [PROJECT…]   # create the entry if needed and refresh its base (default: all)
torca repos url PROJECT        # the clone URL workers get; --local prints the path instead
```

- **Waiting** results in `list` are result branches whose ticket is `in_review` without a pull request.
- Run `fetch` once to create a new project's entry. It reads origin with the `read_token` (else `token`) of the
  project's `promote_via` publisher, or its app installation token with `auth = "app"`; without one, git uses the
  Bridge user's own set-up.
- Put the URL that `url` prints in a worker's `allowed_repos`. It needs `[repos] ssh_host` (exit 2 without it,
  unless `--local` is given).
- All three take `--json`. An unknown project, or one without a `repos` publisher, is exit 6. `list` and `fetch`
  exit 7 when a project failed.

## Reviewing waiting results

A finished ticket of a project whose publisher has `type = "repos"` is `in_review`. `torca review`, run on the Bridge,
shows what is waiting and closes it. It never merges or pushes: you merge in the pull request or by hand.

```sh
torca review [--project P] [--json]     # every waiting result
torca review ID [--json]                # one, with its diffstat, the agent's summary and flag lines
torca review ID --merged [--commit SHA] # you merged it: the ticket becomes done
torca review ID --reject --note TEXT [--requeue]
```

The list shows the branch, the pull request (or `not promoted`), whether verify passed (`passed`, `failed` or `none`)
and how many commits the base has that the branch does not. That count uses the base as the entry last fetched it;
listing and showing do not fetch. The summary is written by the agent: treat it as untrusted.

With `--commit`, the base branch is first fetched into the entry (with the `read_token` or `token` of the
`promote_via` publisher, its app installation token with `auth = "app"`, else your own git set-up). The commit must be on the base branch and contain the result
branch: its tip, or an equivalent change for each of its commits (`git cherry`). A squash merge of a branch with
several commits matches neither, so mark it with `--merged` alone.

`--reject` adds the note as a comment and blocks the ticket. With `--requeue` the ticket is made `ready` again, as
`torca ticket requeue` does; the note is not put into the next prompt. The rejected branch stays in the entry, and an
open pull request stays open.

An unknown ticket exits with 6; a ticket that is not `in_review`, or not on a `repos` project, exits with 5.

## Pruning old result branches

A result branch stays in its entry while its ticket is open. Once the ticket is `done` or `cancelled` and has not
changed for `[repos] keep_days` days (default `30`; `0` never prunes), the Bridge deletes every run of it
(`torca/<id>-<slug>/r1`, `r2`, …). The ticket id in the branch name says whose branch it is.

```sh
torca repos prune [--project P] [--dry-run] [--json]
```

The reconcile pass does the same, at most once a day per entry; each run is recorded as the event `repos.prune`.

Never pruned: a branch of a ticket in any other state, of another project or of no known ticket; the base branch;
anything under `torca/batch/`. Each delete is `git update-ref -d <ref> <old>`, a compare-and-swap against the commit
the plan saw, so a branch that a worker moved in the meantime is kept (`prune` reports it as `kept`). The entry's
`receive.denyDeletes` and hook guard pushes, not local ref updates; pruning leaves them on, so workers still cannot
delete a branch. The branch's reflog goes with it; its commits stay until git collects garbage.

A backup made before the prune keeps the pruned branches: `torca backup` bundles every result branch of every entry
(`repos/<name>.bundle`), so a branch can be fetched back from that bundle. Pruning on the forge is not done.
