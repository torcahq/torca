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

## Commands on the Bridge

A project is in torca repos when its publisher has `type = "repos"`; its entry has the project's name.

```sh
torca repos list               # one row per project: entry, origin, base commit, result branches
torca repos fetch [PROJECT…]   # create the entry if needed and refresh its base (default: all)
torca repos url PROJECT        # the clone URL workers get; --local prints the path instead
```

- **Waiting** results in `list` are result branches whose ticket is `in_review` without a pull request.
- Run `fetch` once to create a new project's entry. It reads origin with the `read_token` (else `token`) of the
  project's `promote_via` publisher; without one, git uses the Bridge user's own set-up.
- Put the URL that `url` prints in a worker's `allowed_repos`. It needs `[repos] ssh_host` (exit 2 without it,
  unless `--local` is given).
- All three take `--json`. An unknown project, or one without a `repos` publisher, is exit 6. `list` and `fetch`
  exit 7 when a project failed.
