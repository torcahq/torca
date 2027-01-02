# Connect GitHub

`torca connect github` gives the Bridge a GitHub token in one step: it checks the token with GitHub, stores it in a
secret file and adds the connection to `torca.toml`. Run it on the Bridge.

With `--app` it creates a GitHub App instead, whose tokens renew themselves: see [github-app.md](github-app.md). That is
the recommended way for a Bridge, and for workers that should hold no GitHub token at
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
| `--repo OWNER/NAME` | also check that the token can push to this repository; repeatable; warns on admin rights of a classic token |
| `--force` | replace the stored token; an existing table is left as it is |
| `--keyring` | store the token in the OS keyring instead of a file (see [below](#file-or-keyring)) |
| `--no-worker-token` | leave this machine's `host.toml` alone (see [below](#the-worker-needs-the-token-too)) |
| `--json` | print `name`, `secret_path`, `checked_repos`, `warnings`, `worker` (`added`, `present`, `skipped` or `manual`), `worker_host_config` and `worker_note` |

Without `--repo` only the token's validity is checked, not what it may do. With it, you must be able to push to
the repository and the token must be allowed to open pull requests there. To find out, torca sends GitHub an empty pull
request, which creates nothing.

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

## The worker needs the token too

The Bridge reads with the token in `torca.toml`, but the worker that publishes (pushes the branch, opens the pull
request) reads its own token from `[secrets]` in its `host.toml`: the entry named like the publisher, else
`github_token`. So after the Bridge's token is stored, `connect github` looks at this machine's `host.toml`:

- If its worker uses this Bridge (`[bridge] api_url`) and has neither an entry named like the publisher nor
  `github_token`, the same reference (`file:` or `keyring:`) is added as `[secrets] <name>`, your comments and
  layout kept, and one line says so. An existing entry is never changed; when it names another token, one
  line says so. Both files are written, or neither: if
  `host.toml` cannot be written the command fails and leaves `torca.toml` and the secret as they were.
- `--no-worker-token` leaves `host.toml` alone.
- If there is no `host.toml` but a worker of this Bridge runs here (plain `torca up` starts one on the default address),
  a `host.toml` with the Bridge's address and the token's reference is made.
- With no worker here, or a `host.toml` for another Bridge, it prints one line instead: each worker that publishes needs its
  own token in its `host.toml` `[secrets]`, with the line to add (`gh = "file:..."`, a file on that machine that holds
  the token). The `--json` fields are `worker` and `worker_note`.

A worker without a token fails its run with `publisher auth: no token: the worker <host> has no GitHub token; add
github_token = "file:..." under [secrets] in its host.toml, then torca resume repo:<name>`. The repository is paused
("has no token", not "rejected its token") until you resume it. A GitHub App needs none of this: see
[github-app.md](github-app.md#workers-without-a-github-token).

## Next

On a machine that runs `torca up`, and when this is the only publisher:

```sh
torca ticket add "TITLE" --repo OWNER/NAME
```

registers the repository with the ticket. With several publishers add `--publisher <name>`.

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

`--keyring` needs the `keyring` extra (`torca-cli[keyring]`). Without a usable keyring backend it writes nothing, exits 4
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

`workflow_push = true` in `[repos.<name>]` makes torca attempt the push. Set it only if the token really has the
permission and you accept the risk above.

## Next steps

To let the landing watch read pull requests, name the publisher in the project's
`[repos.<name>]` table:

```toml
promote_via = "gh"
```

Workers need no token if the project's own publisher is a GitHub App publisher ([github-app.md](github-app.md#workers-without-a-github-token)).
