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

## Tokens

Without a token, git uses the Bridge user's own set-up (SSH keys, credential helper). With a token, the token is
handed to git only as `TORCA_GIT_TOKEN` in the environment of that one fetch or push, read by `.torca-askpass.sh`;
stored credential helpers are switched off for that command (`-c credential.helper=`). The token is never in a
command line, a file or the git configuration, and error messages are redacted. URLs with a password in them are
refused.

## Promoting a result branch

Promotion pushes exactly `refs/heads/<branch>:refs/heads/<branch>` from the entry to the forge: no force, no tags, no
other branch, and only branches under the result prefix.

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
`promote_via` publisher, else your own git set-up). The commit must be on the base branch and contain the result
branch: its tip, or an equivalent change for each of its commits (`git cherry`). A squash merge of a branch with
several commits matches neither, so mark it with `--merged` alone.

`--reject` adds the note as a comment and blocks the ticket. With `--requeue` the ticket is made `ready` again, as
`torca ticket requeue` does; the note is not put into the next prompt. The rejected branch stays in the entry, and an
open pull request stays open.

An unknown ticket exits with 6; a ticket that is not `in_review`, or not on a `repos` project, exits with 5.
