# Quickstart for a team

One Bridge, several worker hosts (Linux, WSL2, macOS) and two projects. Claude does the tickets and Codex takes over
when Claude cannot. Workers push their results to GitHub and open the pull requests, and you (or the forge's auto-merge)
merge them.

The files used here are in [`examples/team`](../examples/team):

| File | Where it goes |
|---|---|
| `torca.toml` | the Bridge, `~/.config/torca/torca.toml` |
| `host-linux.toml`, `host-wsl2.toml`, `host-macos.toml` | what each worker's `~/.config/torca/host.toml` looks like |
| `stories.yaml` | a first batch of tickets |

Replace `example-org/app` and `example-org/site` with your repositories, and `bridge.example.org` with the address
your workers reach the Bridge at. Both repositories need a `make test` target (or change the `verify` commands).

## Before you start

- The **Bridge** is an always-on Linux machine with [uv](https://docs.astral.sh/uv/) and git 2.31 or newer.
- Each **worker** has uv, git 2.31 or newer, the [Claude](operations.md#install-and-join) login and, for the second
  step of the chain, the [Codex CLI](../plugins/torca-runner-codex/docs/runner-codex.md) (`codex login`). A worker without Codex takes Claude jobs only.
  For WSL2 and macOS, read [the WSL2 page](platforms/wsl2.md) and [the macOS page](platforms/macos.md) first.
- A **TLS reverse proxy or tunnel** on `https://bridge.example.org` that forwards to `127.0.0.1:4220`, including
  websockets. torca does not ship one.
- A **GitHub token** for the Bridge with *Contents* and *Pull requests* read and write on both repositories
  ([Connect GitHub](connect-github.md)); each worker pushes and opens pull requests with a token of its own (step 2),
  or borrows one from the Bridge with a [GitHub App](github-app.md#workers-without-a-github-token)..
- Read the [security limits](operations.md#security-limits): the agent runs without a sandbox.

## 1. Set up the Bridge

```sh
# <ref>: a release tag, such as v1.10.0
uv tool install --python 3.12 'torca-cli[gateway,mcp] @ git+https://github.com/torcahq/torca@<ref>' \
  --with 'torca-runner-codex @ git+https://github.com/torcahq/torca@<ref>#subdirectory=plugins/torca-runner-codex'
git clone --depth 1 https://github.com/torcahq/torca torca-source
```

Store the GitHub token first, then put the example configuration in place. `connect github` writes the token to
`~/.config/torca/secrets/github-gh.token`, which the example refers to; the copy then replaces the small
`torca.toml` it wrote. If you already have a `torca.toml`, merge the two by hand instead.

```sh
torca connect github --repo example-org/app --repo example-org/site
cp torca-source/examples/team/torca.toml ~/.config/torca/torca.toml
torca config validate
torca up --no-worker
```

`torca up` starts the Prefect server (on loopback only), the gateway and the Bridge, and applies the queues.
No `[repos.<name>]` entry is needed for a repository: a ticket that names an address (`torca ticket add --repo
https://example.org/example-org/app`, or just `torca ticket add` in a checkout of it) registers it, as long as a
publisher in `torca.toml` serves its host. Entries in the file are copied to the store once
([configuration.md](configuration.md#torcatoml-reposname)).
`torca up` does not survive a reboot; for that, see
[Operations](operations.md#bridge).

## 2. Add the workers

On the **Bridge**, create one token per host. Each is printed once.

```sh
torca hosts token add host-a
torca hosts token add host-b
torca hosts token add host-c
```

On **each worker**, install torca and tell it about the second agent. A worker takes jobs only for the runners in its
own `torca.toml`; `claude` is built in, and Codex is [a package of its own](runner-plugins.md).

```sh
uv tool install --python 3.12 'torca-cli[claude] @ git+https://github.com/torcahq/torca@<ref>' \
  --with 'torca-runner-codex @ git+https://github.com/torcahq/torca@<ref>#subdirectory=plugins/torca-runner-codex'
mkdir -p ~/.config/torca
```

`~/.config/torca/torca.toml` on the worker:

```toml
[runners.codex]
type = "codex_cli"
```

Then join, with that host's name and token. `--token -` reads the token from standard input, which keeps it out of
the shell history. Use `--name host-b --limit 2` on the WSL2 host and `--name host-c --limit 2` on the Mac.

```sh
torca worker join https://bridge.example.org/api --token - --no-service \
  --name host-a --scratch ~/torca-jobs --limit 4
```

`join` writes `host.toml`. Add `allowed_repos` (the two GitHub repositories) above its first table, a `[secrets]` table with the worker's
GitHub token (`github_token = "file:~/.config/torca/secrets/github_token"`, see [Tokens](operations.md#tokens);
not needed with a GitHub App publisher), and the `[guards]` table at the end, as in the example for the platform: [Linux](../examples/team/host-linux.toml),
[WSL2](../examples/team/host-wsl2.toml), [macOS](../examples/team/host-macos.toml). Then check and start:

```sh
torca worker check
torca worker check --probe
torca worker service install
```

The [service page](worker-service.md) has the platform differences; WSL2 also needs a
[scheduled task](platforms/wsl2.md#keep-the-worker-running). `torca status` on the Bridge lists each host as
accepting.

## 3. What the configuration does

| In `torca.toml` | Effect |
|---|---|
| `torca queue set <queue> --weight 2` | this queue (`torca queue list` has the names) gets about two jobs for each job of another queue of the same priority when both have work ([fair share](configuration.md#fair-share)) |
| `[defaults]` `model` | every ticket takes this model, unless its project or the ticket names another ([models](configuration.md#which-model-a-ticket-takes)) |
| `publisher = "gh"` | the worker pushes its result branch to GitHub and opens the pull request ([connect GitHub](connect-github.md)) |
| `promote_via = "gh"` | the forge the Bridge reads pull requests through ([landing](landing.md)) |
| `[budget]` | at most 40 jobs and 20 US dollars a day; then intake pauses until midnight UTC ([budgets](budgets.md)) |

Workers open the pull requests; you merge them ([where the merge gate went](removed-gate.md)).

## 4. Add the first tickets

On the Bridge, look at [`stories.yaml`](../examples/team/stories.yaml), change it to your work, then check it, add it
and approve it. The tickets are added `held` and nothing runs before the approval.

```sh
torca ticket add --from torca-source/examples/team/stories.yaml --dry-run
torca ticket add --from torca-source/examples/team/stories.yaml
torca ticket list --state held
torca ticket approve --batch <batch>
```

The `add` command prints the batch id and the queue it made: torca puts the tickets of one call in a new queue with a
name of two words, such as `white-snow`. To add more tickets to it later, name it: `torca ticket add ... --queue
white-snow` ([ticket queues](ticket-queues.md)). Watch the work:

```sh
torca status
torca status --budgets
torca ticket show 1
```

The first ticket runs, its pull request opens on `example-org/app`, and you merge it. The
tickets that depend on it (`after`) start when it is `done`.

## 5. Let a planning agent write tickets

```sh
torca mcp setup-line --on bridge
```

It prints a `claude mcp add` line. Run that line on your workstation, where `bridge` is the SSH name of the Bridge.
The agent can then read the ticket guide, check a story file and add its tickets, always `held`. See
[the MCP server](mcp.md), including the permissions to deny to the agent.

## 6. Optional: see it in a browser

[torca webOS](https://github.com/torcahq/torca-webos) is a web app that shows the Bridge's tickets, runs and costs. It is free to
host yourself and not needed for anything above. The Bridge needs Linux or WSL2, as in this guide; the web app also runs on
macOS. Install it on the Bridge machine, then create a connection token in it and run, on the Bridge:

```sh
torca web connect --url http://127.0.0.1:3310 --token -
torca web run
```

Use an `https://` address if the web app runs on another machine. [Connecting a web app](cloud.md) has the details.

## When something does not move

```sh
torca intake --dry-run
torca doctor
```

`intake --dry-run` says why a waiting ticket is not handed out. The [runbook](operations.md#runbook) covers the rest.
