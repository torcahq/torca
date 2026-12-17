# Moving a project to torca repos and promote

This is the operator's step list for moving a project from the worker-side `github` publisher (Release 1: each worker
holds a GitHub token, pushes the result branch and opens the pull request) to [torca repos](repos.md) and
[promote](promote.md) (Release 1.1: workers push to the Bridge over SSH and hold no GitHub token; the Bridge pushes the
branch to GitHub and opens the pull request).

The examples use the project `web` on `https://github.com/example-org/web.git`, a Bridge that workers reach as
`bridge.example.org` (the `Host` alias of step 5), and the default repos folder `<data dir>/repos`. Run each step where
it says: **on the Bridge** (as the user that runs `torca bridge run`) or **on each worker**. Do the steps in this order.
Nothing changes for running jobs until step 9.

## 1. Upgrade the Bridge and all workers first

Install the Release 1.1 torca on the Bridge **and on every worker** before you change any configuration. A Bridge that
sends a job of a `repos` project to an older worker gets a failed job: the older worker does not know `publish.type` and
publishes with the `github` publisher. An older torca also rejects `promote`, `promote_via` and `[repos]` as unknown
keys.

Restart the Bridge and the workers (`torca worker run`) after the upgrade.

## 2. Tell workers how to reach the Bridge: `[repos] ssh_host`

On the Bridge, in `torca.toml`:

```toml
[repos]
ssh_host = "bridge.example.org"
```

`ssh_host` is `host` or `user@host` as workers reach the Bridge over SSH, on your private network or VPN. Here it is a
`Host` alias that every worker defines in its `~/.ssh/config` (step 5), so the address and user live in one place on
each worker. The workers' clone URL becomes `ssh://<ssh_host><repos folder>/<project>.git`. A worker that runs on the
Bridge machine itself uses the entry on disk (`file://`) and needs no SSH.

## 3. One git-only key per worker

On each worker, as the worker's user, create a key that is used for nothing else:

```sh
ssh-keygen -t ed25519 -N '' -C 'torca worker-1' -f ~/.ssh/torca_repos
```

and name it in that worker's `host.toml`:

```toml
[repos]
ssh_key = "~/.ssh/torca_repos"
```

One key per worker lets you revoke one worker by deleting one line in step 4. Copy only the public half
(`~/.ssh/torca_repos.pub`) to the Bridge.

## 4. Authorize each key on the Bridge: `torca repos authorize`

On the Bridge, print the `authorized_keys` line for each worker key, check it, and append it:

```sh
torca repos authorize --key-file worker-1.pub --allow web
torca repos authorize --key-file worker-1.pub --allow web >> ~/.ssh/authorized_keys
```

The line pins the key to `torca repos serve` (git fetch and push of torca repos only) with `restrict` (no shell, no
forwarding, no terminal). `--allow web` limits the key to that entry; leave it out to allow every entry, or list several
(`--allow web,lib`).

The forced command finds the repos folder in the Bridge user's own `torca.toml` (`[repos] path`, else
`<data dir>/repos`). If the Bridge runs with `--config` or `TORCA_CONFIG` pointing elsewhere, give the folder with
`--root <repos folder>`, or the forced command looks in the wrong place and refuses every entry. Details:
[repos-ssh.md](repos-ssh.md).

## 5. `known_hosts` on each worker

Each worker must know the Bridge's SSH host key before its first job, or the clone fails. On each worker, fetch the key,
compare its fingerprint with the one the Bridge prints (`ssh-keygen -lf /etc/ssh/ssh_host_ed25519_key.pub`), and only
then add it to `~/.ssh/known_hosts`. Then define `bridge.example.org` as a `Host` alias in the worker's
`~/.ssh/config` with the Bridge's address, its user, `IdentityFile ~/.ssh/torca_repos`, `IdentitiesOnly yes` and
`StrictHostKeyChecking yes`. The exact commands and the alias are in
[repos-ssh.md](repos-ssh.md#3-known_hosts-on-the-worker).

## 6. Allow the entry's URL on each worker: `allowed_repos`

A worker checks every job's clone URL against its `allowed_repos`. For a `repos` project that is the entry's `ssh://`
URL, not the GitHub URL. After the switch in step 9, the Bridge prints it:

```sh
torca repos url web
```

```text
ssh://bridge.example.org/home/torca/.local/share/torca/repos/web.git
```

Before step 9, `torca repos url` refuses a project that does not use a `repos` publisher yet (exit 6), so write the URL
by hand: `ssh://<ssh_host>` followed by the absolute path `<repos folder>/<project>.git`. Check it against
`torca repos url web` after step 9.

On each worker, add it to `host.toml`, next to the GitHub URL as long as other projects still use it:

```toml
allowed_repos = [
  "https://github.com/example-org/web.git",
  "ssh://bridge.example.org/home/torca/.local/share/torca/repos/web.git",
]
```

## 7. Check each worker: `torca worker check`

On each worker:

```sh
torca worker check
```

The `code_store` line runs `git ls-remote` over SSH, with the `[repos]` settings of `host.toml`, on each torca repos URL
in `allowed_repos`. Until the entry exists (step 10), the expected answer is `torca repos serve: refused: not a torca
repo: …`: SSH, the key, `known_hosts` and the forced command all worked. Any other answer (`Permission denied
(publickey)`, `Host key verification failed`, a timeout) must be fixed first; the line says what to check. Run it again
after step 10: it then says `ok`.

## 8. Connect the Bridge to GitHub: `torca connect github --app`

On the Bridge:

```sh
torca connect github --app
```

It creates a private GitHub App for torca with one click on GitHub, stores the app's key in the Bridge's secrets
folder and adds `[publishers.gh]` (`type = "github"`, `auth = "app"`) to `torca.toml`. Then install the app on
`example-org` and tick `web`: the command prints the link. No token to renew, on any machine. See
[github-app.md](github-app.md).

A personal token still works: `torca connect github --repo example-org/web` (see
[connect-github.md](connect-github.md)).

## 9. Switch the project: `publisher`, `promote`, `promote_via`

On the Bridge, in `torca.toml`, add a `repos` publisher once and point the project at it:

```toml
[publishers.store]
type = "repos"

[projects.web]
repo = "https://github.com/example-org/web.git"
publisher = "store"
promote = "on_pass"     # or "manual": promote with `torca promote`
promote_via = "gh"
```

`repo` stays the GitHub URL: tickets and pull requests still name it. Check the file with `torca config validate`. It
refuses `promote_via` that is not a `type = "github"` publisher, `promote` or `promote_via` on a project whose publisher
is not `type = "repos"`, and `promote = "on_pass"` without `promote_via`.

Jobs that start from now on push to torca repos. A ticket already `in_review` with a pull request from the old
publisher stays as it is.

## 10. Create the entry: `torca repos fetch`

On the Bridge:

```sh
torca repos fetch web
torca repos list
```

`fetch` creates the entry `<repos folder>/web.git` and fetches the base branch from GitHub with the token of
`promote_via`. Intake would do the same before the project's next job; doing it now lets you run step 7 again and see
`ok` before a job depends on it.

## 11. Remove and revoke the worker tokens

When no project that a worker serves uses a `type = "github"` publisher any more:

1. On each worker, delete the token entries from `host.toml` `[secrets]` (the entry named like the old publisher, and
   `github_token`) and delete the secret files they point to. Remove the GitHub URLs from `allowed_repos`.
2. On GitHub, revoke each of those tokens, so that a copy left in a backup or a shell history is useless.
3. Restart the worker and run `torca worker check` once more.

From now on a worker holds only its SSH key, which can fetch and push `torca/…` branches of the entries it is allowed,
and nothing else. The only GitHub token is the Bridge's.

## Going back

To move a project back, first promote what is waiting (`torca promote --all --project web`): result branches stay in
the entry and never reach GitHub otherwise, and `torca promote` only works while the project still promotes. Then set
its `publisher` to the `type = "github"` publisher again and remove `promote` and `promote_via`. Workers then need a
GitHub token in `[secrets]` again.
