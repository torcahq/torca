# Connect GitHub

`torca connect github` gives the Bridge a GitHub token in one step: it checks the token with GitHub, stores it in a
secret file and adds the connection to `torca.toml`. Run it on the Bridge.

With `--app` it creates a GitHub App instead, whose tokens renew themselves: see [github-app.md](github-app.md). That is
the recommended way for a Bridge that promotes from torca repos, and for workers that should hold no GitHub token at
all: with the app as a project's own publisher, the Bridge lends each job a one-hour token
([how](github-app.md#workers-without-a-github-token)).

```sh
torca connect github --repo example-org/app
```

It asks for the token without showing it. To pipe the token in, for example from a password manager, use
`--token-stdin`; without it, the command refuses to run when standard input is not a terminal.

```sh
torca connect github --token-stdin --repo example-org/app < token-file
```

The token needs **Contents: read and write** and **Pull requests: read and write** on the repositories the Bridge
pushes to, and no admin rights.

| Option | Meaning |
|---|---|
| `--name NAME` | name of the `[publishers.<name>]` table (default `gh`) |
| `--token-stdin` | read the token from standard input |
| `--api-url URL` | API address of a GitHub Enterprise server |
| `--repo OWNER/NAME` | also check that the token can push to this repository; repeatable; warns on admin rights |
| `--force` | replace the stored token; an existing table is left as it is |
| `--keyring` | store the token in the OS keyring instead of a file (see [below](#file-or-keyring)) |
| `--json` | print `name`, `secret_path`, `checked_repos` and `warnings` |

Without `--repo` only the token's validity is checked, not what it may do.

## What it writes

The token goes to `secrets/github-<name>.token` in the config folder (folder mode 0700, file mode 0600) and nowhere
else. `torca.toml` gets a reference to that file; your comments and layout are kept:

```toml
[publishers.gh]
type = "github"
token = "file:/home/<user>/.config/torca/secrets/github-gh.token"
```

[`torca backup`](operations.md) includes the secrets folder, so keep backups as private as the token.

Nothing is written if a check fails (exit 4). An existing table or secret file is refused without `--force`
(exit 5). To replace an expired token, run the command again with `--force` and the same `--name`.

## File or keyring

By default the token goes to a secret file, as above. With `--keyring` it goes to the OS keyring instead, and
`torca.toml` refers to the entry:

```sh
torca connect github --name gh --keyring --repo example-org/app
```

```toml
[publishers.gh]
type = "github"
token = "keyring:torca/gh"
```

- **Use the keyring** on a workstation, or a Bridge that runs within your desktop session.
- **Use `file:`** (the default) on headless servers and for services started without a desktop session: they usually
  have no keyring, or cannot unlock it.

`--keyring` needs the `keyring` extra (`torca[keyring]`). Without a usable keyring backend it writes nothing, exits 4
and says to use the file storage. The process that reads the token must be able to open the same keyring, as the same
user. `torca backup` does not include keyring entries: after a restore on another machine, connect again. With
`--keyring`, `secret_path` in the `--json` output holds the reference.

A `keyring:<service>/<name>` reference works wherever a secret ref does, for entries you stored yourself too.

## Workflow files

Do not give the token of a worker the **Workflows** permission. A workflow runs with the repository's secrets and
its `GITHUB_TOKEN`, and a push to a branch of the repository can start it before anyone has read it. An agent that
can push workflow files can therefore change CI, and reach those secrets, without a review.

A job whose result changes `.github/workflows/` is blocked after its first run, without a retry, with the detail
`workflow_push_refused: <files>`. By default torca does not even try the push. `torca ticket show` gives the reason.
The commits stay in the job's workspace on the worker (`repo/`, on the run's branch), and a maintainer publishes
them with a token that has the Workflows permission. Do this soon: the clone of a failed job is kept for
`keep_failed_h` hours (48 by default).

`workflow_push = true` in `[projects.<name>]` makes torca attempt the push. Set it only if the token really has the
permission and you accept the risk above.

## Next steps

For a project that uses torca repos and promote, set these in its `[projects.<name>]` table. They need a torca
version with repos and promote; a version without them rejects `promote_via` as an unknown key.

```toml
promote_via = "gh"
publisher = "<repos publisher>"
```

Workers on repos projects need no token, and neither do workers of a project whose own publisher is a GitHub App
publisher ([github-app.md](github-app.md#workers-without-a-github-token)).
