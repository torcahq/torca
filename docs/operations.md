# Operating torca

How to set up a **Bridge** (the always-on machine that holds the queue), a **Linux worker** and a **WSL2 worker**,
and how to run them. Every configuration key is listed in [configuration.md](configuration.md).

Read [security.md](security.md) before you add a worker.

Day to day: [Runbook](#runbook), [Monitoring](#monitoring),
[Upgrade](#upgrade), [Backup](#backup) and [Restore](#restore).

Placeholders used below:

| Placeholder | Meaning |
|---|---|
| `<ref>` | the git tag to install, for example `v0.1.0` (use `main` while no tag exists) |
| `<private-address>` | the Bridge's address on your private network or VPN |
| `<distro>` | the name of the WSL2 distribution (`wsl.exe -l` lists them) |

Install the same `<ref>` on the Bridge and on every worker.

## Bridge

The Bridge runs two services: a Prefect server of its own, and `torca bridge run`. You need
[uv](https://docs.astral.sh/uv/) and git.

### One-command start

On a single machine, `torca up` replaces the steps below: it starts a Prefect server of torca's own, the Bridge and
a worker, each as a background process, and it is safe to run again.

```sh
uv tool install --python 3.12 'torca-cli'
torca up                          # the server listens on 127.0.0.1:4210
torca down                        # stops what `torca up` started
```

What `torca up` does, in order:

1. If `~/.config/torca/torca.toml` is missing, it writes a minimal one: a new installation id and `[prefect] api_url`
   for the address the server listens on. Without `--bind`, the address comes from the existing
   `api_url`. With another `--bind`, it changes `api_url` there, and in `host.toml` when this machine's worker used
   the old address; while torca still runs on the old address it exits with code 2 and says to run `torca down` first.
2. It starts the Prefect server (SQLite and logs in `~/.local/share/torca/prefect/`), unless one of torca's is
   already running and healthy, or `--external URL` names a server you run yourself.
3. It runs `torca bridge apply`.
4. It starts `torca bridge run`, unless a Bridge is already running, and then `torca worker run`, unless
   `--no-worker` is given or a worker is already running. Their logs and pid files are `bridge.log`, `bridge.pid`,
   `worker.log` and `worker.pid` in `~/.local/state/torca/`. The worker reads `host.toml`; without one it uses the
   default address `http://127.0.0.1:4210/api`; with another `--bind`, `torca up` writes a `host.toml` with that
   address. A note says when an agent is missing or not logged in on this machine; after you log in, the worker
   notices within about a minute.
5. With a `[cloud]` table (see [cloud.md](cloud.md)), it starts `torca web run` unless `--no-web` is given or a
   connector already runs (the connector's lock is held, by `torca up` earlier or by a service you made). Its log
   and pid file are `web.log` and `web.pid` next to the others. A connector that fails to start (a refused token,
   an unreachable address) does not stop the Bridge or the worker: `torca up` prints a note with the log's path and
   exits as before, and after a refused token the connector stays stopped until `torca web connect` stores a new one.
6. It prints the dashboard address (`[prefect] ui_url`, else the server's address) and the `torca worker join` line
   for other machines, or, while the server answers on this machine only, a note on how to open it. One line says `web app: connected to <url>, sending`, or, without `[cloud]`,
   `web app: not connected` and where to see your tickets in a browser (torca webOS). With `--json` the same facts
   are the fields `web` (`started`, `waiting`, `running`, `failed`, `skipped` or `not configured`) and `web_url`.

Every process gets torca's own Prefect settings: no `PREFECT_*` variable or Prefect profile of yours reaches it.

| Option | Meaning |
|---|---|
| `--bind HOST:PORT` | where the server listens (default `127.0.0.1:4210`). Another host than loopback lets workers on other machines in; read [Security limits](#security-limits) first |
| `--external URL` | use this Prefect server and start none; `torca down` leaves it alone |
| `--no-worker` | start no worker on this machine |
| `--no-web` | do not start the web connector, although `[cloud]` is configured |
| `--foreground` | keep the server, the Bridge, the worker and the connector attached to the terminal and stop them on Ctrl-C (for macOS and tmux) |

`torca down` stops the web connector, the worker, the Bridge and the server that `torca up` started, in that order: SIGTERM, then
SIGKILL after 20 seconds. It only signals the processes its pid files name, so a Bridge, worker or connector you started
another way (a systemd unit, for example) keeps running. It is safe to run again.

`torca up` does not install services; for a Bridge that survives a reboot use the units below.

#### Then GitHub and the first ticket

On the same machine, two commands are left:

```sh
torca connect github --repo OWNER/NAME        # asks for the token; checks it with GitHub
torca ticket add "TITLE" --repo OWNER/NAME    # then approve it, as the command says
```

`connect github` stores the token for the Bridge in `torca.toml`, and, because the worker of this machine needs it
too, also adds it to `host.toml` under `[secrets]` (the worker publishes from its own machine). Without a token the
worker cannot publish: the run stops with `publisher auth: no token: the worker <host> has no GitHub token`, and
`repo:<name>` is paused until you add `github_token = "file:..."` under `[secrets]` in that `host.toml` and run
`torca resume repo:<name>`. `--repo` of `ticket add` takes an address or `OWNER/NAME` and works as it is when this is the
only publisher. Details: [connect-github.md](connect-github.md#the-worker-needs-the-token-too).

### The Prefect server unit

torca uses an external Prefect server with its own virtual environment, `PREFECT_HOME` and port (4210), so it never
touches another Prefect server on the machine.

```sh
uv venv --python 3.12 ~/torca-prefect/.venv
uv pip install --python ~/torca-prefect/.venv/bin/python 'prefect>=3.9.8,<3.10'
mkdir -p ~/.config/systemd/user
curl -fsSL -o ~/.config/systemd/user/torca-prefect.service \
  https://raw.githubusercontent.com/torcahq/torca/<ref>/docs/examples/systemd/torca-prefect.service
```

The unit listens on `127.0.0.1` only. For workers on other machines, change `--host 127.0.0.1` in `ExecStart` to
`--host <private-address>`. **The server has no authentication**: anyone who can reach it can submit jobs, which run
commands on your workers. Never expose it to a public or shared network.

```sh
systemctl --user daemon-reload
systemctl --user enable --now torca-prefect.service
loginctl enable-linger "$USER"     # keeps the services running when you are logged out
```

### Install torca and configure it

```sh
uv tool install --python 3.12 'torca-cli'
```

Write `~/.config/torca/torca.toml`. A minimal one:

```toml
[prefect]
api_url = "http://127.0.0.1:4210/api"     # or http://<private-address>:4210/api, as in the unit

[publishers.github]
type       = "github"
read_token = "file:~/.config/torca/secrets/github_read_token"

[repos.api]
repo      = "https://github.com/example-org/api.git"
publisher = "github"

[repos.api.verify]
commands = ["make test"]
```

Create the read token file (see [Tokens](#tokens)), then check the configuration and the Prefect objects:

```sh
torca config validate
torca bridge apply --dry-run
torca bridge apply
```

### Run the Bridge

`torca bridge run` applies the Prefect objects, then serves intake, report and reconcile in the foreground. Install
it as a service:

```sh
curl -fsSL -o ~/.config/systemd/user/torca-bridge.service \
  https://raw.githubusercontent.com/torcahq/torca/<ref>/docs/examples/systemd/torca-bridge.service
systemctl --user daemon-reload
systemctl --user enable --now torca-bridge.service
```

### The web connector unit

With `torca up` you do not need this: it starts `torca web run` too. If you run the Bridge as a service instead, and
want the [web app](cloud.md) connected, run `torca web connect` once (see [cloud.md](cloud.md)) and give the connector
a unit of its own. The Bridge needs Linux or WSL2, as everywhere in this guide.

```sh
curl -fsSL -o ~/.config/systemd/user/torca-web.service \
  https://raw.githubusercontent.com/torcahq/torca/<ref>/docs/examples/systemd/torca-web.service
systemctl --user daemon-reload
systemctl --user enable --now torca-web.service
```

It restarts 30 s after a failure. Use it or `torca up`, not both: while one connector runs, a second one exits at once. A refused token (`401`) makes it exit at once each time, without calling the service,
until `torca web connect` stores a new token; a `409` or `426` is also an exit with status 1, so read `journalctl --user -u torca-web`
and fix the cause. If `torca up` is also run, it sees the running connector and does not start a second one.

Add a first ticket once a worker is up:

```sh
torca ticket add "Add CSV export to the reports page" --repo api --body "Export the visible rows as CSV."
torca status
torca ticket show 1
```

### The gateway

Worker hosts outside the Bridge machine should reach it through `torca gateway run`: Prefect then stays on
loopback, each host has its own token, and TLS ends in a reverse proxy or tunnel you put in front. See
[gateway.md](gateway.md) for the `[gateway]` table and the limits. `torca up` starts it when `[gateway] enabled`
is true. With the systemd units, write `~/.config/systemd/user/torca-gateway.service`:

```ini
[Unit]
Description=torca gateway
After=torca-prefect.service

[Service]
ExecStart=%h/.local/bin/torca gateway run
Restart=always

[Install]
WantedBy=default.target
```

```sh
systemctl --user daemon-reload
systemctl --user enable --now torca-gateway.service
torca hosts token add host-a       # printed once; copy it to the worker
torca hosts token list
```

### Backup

`torca backup` writes one backup of the Bridge's data. It is safe while the Bridge runs.

```sh
torca backup                                   # to <data dir>/backups/, keeping the newest 14
torca backup --to ~/torca-backups --keep 30
```

Each backup is a folder named by its UTC time (`YYYYMMDDTHHMMSSZ`):

| File | Content |
|---|---|
| `store.sqlite3` | a consistent copy of the store, `torca.db`: every ticket and its history |
| `config.tar.gz` | the config folder (`~/.config/torca/`): `torca.toml`, `projects/` and **`secrets/`, your tokens in clear text** |
| `manifest.json` | the format and torca versions, the time, and each file's size and SHA-256 |

Backups are not encrypted. Keep them as private as the tokens themselves. After writing a backup, torca deletes the
oldest backup folders beyond `--keep` in the target folder, and nothing else there.

Only the config folder is archived. A `torca.toml` named with `--config` or `TORCA_CONFIG`, and secret files outside
the config folder, are not in the backup.

A store that still has torca repos entries from an older version keeps their bundles in the backup
([removed-repos.md](removed-repos.md)); `torca restore` does not unpack them.

Secrets kept in the OS keyring (`keyring:` references) and secret files outside the config folder are not
included either; note where they come from. The store holds gateway tokens only as hashes.
`torca bridge upgrade` also writes a backup, to `<data dir>/backups/`.

The Prefect server's own database is **not** included. It holds run history only; torca's tickets do not depend on
it.

The default target is on the same disk as the data, so it does not protect against a lost disk. Point `--to` at
another disk, or copy the folders to another machine.

To run it daily with a systemd user timer, write `~/.config/systemd/user/torca-backup.service`:

```ini
[Unit]
Description=torca backup

[Service]
Type=oneshot
ExecStart=%h/.local/bin/torca backup
```

and `~/.config/systemd/user/torca-backup.timer`:

```ini
[Unit]
Description=Daily torca backup

[Timer]
OnCalendar=daily
Persistent=true

[Install]
WantedBy=timers.target
```

```sh
systemctl --user daemon-reload
systemctl --user enable --now torca-backup.timer
```

### Restore

`torca restore DIR` restores the store from a backup folder (`store.sqlite3`, `config.tar.gz` and
`manifest.json`, as written by `torca backup`). Stop the service, restore, start it again:

```sh
systemctl --user stop torca-bridge.service
torca restore ~/torca-backups/<time>          # checks the backup and says what it would do
torca restore ~/torca-backups/<time> --yes
systemctl --user start torca-bridge.service
```

Do not run other `torca` commands that change tickets meanwhile. The old store is kept next to the new one as
`torca.db.before-restore-<time>`. The config is not unpacked: the command prints where `config.tar.gz` is and the
`tar` command to restore it. The Prefect server's database is not part of this.

## Linux worker

By default the worker runs the agent with no sandbox, so **its Linux user is the only boundary**
([sandbox modes](security.md#sandbox-modes) narrow what a job can write). Give it a dedicated user
without sudo, whose home holds only torca, the Claude login, the worker's token and the job folders.

### Create the user

As an administrator of the worker machine:

```sh
sudo useradd -m -s /bin/bash torca          # do not add it to sudo, wheel or adm
sudo chmod 700 /home/torca
chmod 750 "$HOME"                           # your own home: the worker must not read it
sudo loginctl enable-linger torca
```

If your jobs need Docker, `sudo usermod -aG docker torca`. Members of the `docker` group can become root, so this
removes the boundary; rootless Docker avoids that.

Then switch to the new user. The rest of this section runs as `torca`:

```sh
sudo -iu torca
```

### Install and join

Install uv (see [uv](https://docs.astral.sh/uv/)) and git, then torca with the Claude runner, and log in to Claude.
The SDK package ships its own `claude` program; use it if `claude` is not installed for this user:

```sh
uv tool install --python 3.12 'torca-cli[claude]'
~/.local/share/uv/tools/torca-cli/lib/python3.12/site-packages/claude_agent_sdk/_bundled/claude auth login
```

Join the pool. `join` writes `~/.config/torca/host.toml`, checks the machine and prints how to start the worker. It
refuses to replace an existing `host.toml` without `--force` (which rewrites the file, so re-add your own keys).

```sh
torca worker join http://<private-address>:4210 --no-service --name host-a \
  --scratch ~/torca-jobs --limit 2
```

Through the [gateway](gateway.md#joining-through-the-gateway), join with the public address and the host's
token instead. `--token -` reads the token from standard input, so it stays out of the shell history:

```sh
torca worker join https://bridge.example.org/api --token - --no-service --name host-a \
  --scratch ~/torca-jobs --limit 2
```

A worker that publishes to the forge itself needs a token (unless the project's publisher is a
[GitHub App](github-app.md#workers-without-a-github-token)): add the worker's token (see [Tokens](#tokens)) to `host.toml`:

```toml
[secrets]
github_token = "file:~/.config/torca/secrets/github_token"
```

Optional but recommended: `allowed_repos = ["example-org/api"]` (a top-level key, so put it above the first
`[table]`). The worker then refuses jobs for any other repository.

```sh
torca worker check
torca worker check --probe
```

`worker check` also warns (`forge_tokens`) when no `[secrets]` token can read a GitHub repository in `allowed_repos`;
it sends the `[secrets]` whose names start with `github` (`github_token`, or named like a `github` publisher) to
the GitHub API to find out, never other secrets, and does not check write access.

Capabilities are declared with `--capability` (repeatable) and matched against a route's `requires`. A worker needs a
`torca.toml` of its own only if the Bridge changes `[prefect].pool` or `[reconcile].lease_timeout_s`.

### The worker service

Still as `torca`, let torca write, enable and start the systemd user unit (linger is already on):

```sh
export XDG_RUNTIME_DIR=/run/user/$(id -u)
torca worker service install --dry-run
torca worker service install
```

The unit keeps the `PATH` of the shell you run this in, so first put the tools your verify commands need (uv, bun
and so on) on it. See [The worker as a service](worker-service.md), also for macOS and for removing a worker.
[`torca worker upgrade`](worker-upgrade.md) needs this service. A [sandbox](sandbox.md#configuring-a-host) and the
[janitor](janitor.md) are set in `host.toml`.

`torca status` on the Bridge should now list the host as accepting. Platform notes:
[macOS](platforms/macos.md), [WSL2](platforms/wsl2.md).

## WSL2 worker

A WSL2 worker is set up like a Linux worker, inside the distribution, with the differences below. It needs no
systemd unit: a Windows scheduled task keeps it running.

Create the `torca` user, install, log in and join as for a Linux worker (skip the linger and service steps). Then:

- `--limit` is **required** on WSL2: a default based on the core count can exhaust the distribution's memory.
- Keep job folders on the Linux file system (`--scratch ~/torca-jobs`), not under `/mnt/c`.
- Set the guards in `host.toml`. `min_free_ram_gb` stops the worker taking jobs when memory runs short, and
  `extra_disk_paths` also watches the Windows drive that holds the distribution's virtual disk.

```sh
torca worker join http://<private-address>:4210 --no-service --name host-b \
  --scratch ~/torca-jobs --limit 4
```

```toml
[guards]
min_free_ram_gb  = 14          # tune to your machine
min_free_disk_gb = 60
extra_disk_paths = ["/mnt/c"]

[secrets]
github_token = "file:~/.config/torca/secrets/github_token"
```

### Keep Windows out of the worker's reach

A separate Linux user does not by itself protect Windows: by default every WSL user can read the Windows drives and
start Windows programs as the signed-in Windows user. In `/etc/wsl.conf`, then `wsl --shutdown` from Windows:

```ini
[automount]
options = "metadata,umask=077"

[interop]
enabled = false
appendWindowsPath = false
```

`umask=077` leaves the drive to the default user (the disk guard still reads its free space). Check that anything
else you run in the distribution, for example Docker Desktop's integration, still works, and verify as `torca` that
`ls /mnt/c/Users` is denied.

### The scheduled task

One Windows scheduled task at logon runs the worker in the foreground, in effect
`wsl.exe -d <distro> -- torca worker run`. It is both the keep-alive (WSL stops a distribution with nothing running
in the foreground) and the supervisor. The task runs it through a small script, so that `~/.local/bin` is on the
`PATH` and the distribution stays up while torca is not set up yet.

As `torca` inside the distribution, create `~/torca-worker/run.sh`:

```bash
#!/bin/bash
if command -v torca >/dev/null && [ -f "$HOME/.config/torca/host.toml" ]; then
  exec torca worker run
fi
exec sleep infinity
```

In PowerShell on Windows, as the user who signs in to the machine:

```powershell
$action   = New-ScheduledTaskAction -Execute 'conhost.exe' `
  -Argument '--headless wsl.exe -d <distro> -u torca -- bash -l ~/torca-worker/run.sh'
$atLogon  = New-ScheduledTaskTrigger -AtLogOn -User $env:USERNAME
$repeat   = New-ScheduledTaskTrigger -Once -At (Get-Date) -RepetitionInterval (New-TimeSpan -Minutes 5)
$settings = New-ScheduledTaskSettingsSet -MultipleInstances IgnoreNew -ExecutionTimeLimit ([TimeSpan]::Zero)
$who      = New-ScheduledTaskPrincipal -UserId $env:USERNAME -LogonType Interactive
Register-ScheduledTask -TaskName 'torca-worker' -Action $action -Trigger $atLogon, $repeat `
  -Settings $settings -Principal $who
Start-ScheduledTask -TaskName 'torca-worker'
```

The five-minute repeat starts the worker again if it exits; `IgnoreNew` keeps it to one copy. The task runs only
while that Windows user is signed in.

**A restarted distribution loses its running jobs** (`wsl --shutdown`, a Windows restart, an update). Reconcile on
the Bridge notices the lost host and runs them again from the start; see [Upgrade](#upgrade) for the timing.

## Tokens

Secrets are never written into a configuration file, only references to them: `file:PATH`, `env:NAME` or
`keyring:SERVICE/NAME` (see [File or keyring](connect-github.md#file-or-keyring)). Prefer `file:` for services, because services do not inherit your shell's variables. A secret file must be owned by the user that reads
it and have mode 0600 (or 0400), or torca refuses it.

```sh
mkdir -p ~/.config/torca/secrets && chmod 700 ~/.config/torca/secrets
(umask 077; cat > ~/.config/torca/secrets/github_token)   # paste the token, Enter, Ctrl-D
```

On the Bridge, do the same with the file name `github_read_token`.

These are for a project that publishes to GitHub from its workers. For the other forges and the
GitHub App, see [the forge token on the Bridge](security.md#the-forge-token-on-the-bridge).

| Token | Where | GitHub fine-grained permissions |
|---|---|---|
| Worker token, **one per worker** | `host.toml` `[secrets]`, as `github_token` (or the publisher's name) | Contents: read and write; Pull requests: read and write; only the repositories that worker builds (read is enough for `context_repos`) |
| Bridge read token | `torca.toml` `[publishers.<name>] read_token` | Pull requests: read; the project repositories |

The Bridge uses the read token to see merged pull requests and mark their tickets `done`. Protect your base
branches on GitHub as well: torca never pushes to them, but the agent can read the worker's token.

The Claude login is not a torca token: it stays where `claude auth login` puts it, in the worker user's home.

### Clean up containers with `after_job`

Containers that a job started outlive the agent's processes. `after_job` commands run on the worker after every job,
with `TORCA_JOB_ID` and `TORCA_JOB_SLOT` set. Label containers in your project's scripts
(`docker run --label torca.job="$TORCA_JOB_ID" …`, or `labels:` in a Compose file), then:

```toml
[repos.api]
repo      = "https://github.com/example-org/api.git"
publisher = "github"
after_job = ["docker ps -aq --filter label=torca.job=\"$TORCA_JOB_ID\" | xargs -r docker rm -f"]
```

Each command has 60 seconds. `TORCA_JOB_SLOT` (0 to limit−1) is useful for ports that must not collide.

## `torca doctor`

Run on the Bridge: one command that says whether the installation is ready, and why not.

```sh
torca doctor
torca doctor --json
```

It reads Prefect and GitHub and changes nothing there. The checks, in this order:

| Check | Passes when | If not |
|---|---|---|
| `config` | `torca.toml` and `projects/*.toml` load and validate | fail; only `settings` is also listed |
| `settings` | listed only when a file holds old names or removed settings ([notices](cli.md#notices-about-the-settings-files)) | warning |
| `prefect` | `[prefect] api_url` answers its health endpoint | fail; `pool` and `hosts` are skipped |
| `pool` | the work pool exists, with a queue for `default` and for each route a project uses | fail |
| `publisher:<name>` | its `read_token` (else `token`) reads each of its projects' repositories and lists their pull requests | fail |
| `hosts:<route>` | a host with a fresh report is accepting work of the route | warning |
| `projects` | each project's route and publisher exist | fail |
| `identity` | no project with a public GitHub repository (as its publisher check read it) is left without a `[git]` identity | warning |
| `backup` | the last successful `torca backup` is at most 2 days old | warning |

Exit code 0 means no check failed (warnings are allowed), 3 that Prefect is unreachable, 4 any other failure,
including an invalid configuration. To check a worker host, run `torca worker check` on it.

## Runbook

Run these on the Bridge unless said otherwise. From a workstation, put `--on <host>` before the command
([remote CLI](remote-cli.md); `worker …` commands do not run remotely).

| Command | What it does |
|---|---|
| `torca status` | pauses, queues, every unfinished job and the hosts |
| `torca status --budgets` | [budget](budgets.md) use and when a reached cap resets |
| `torca pause` | stop new work; running jobs finish |
| `torca resume all` | lift the pause made by `torca pause` |
| `torca intake --dry-run` | why each waiting ticket is not starting |
| `torca intake --now` | run a dispatcher pass now |
| `torca ticket list --attention` | blocked tickets and tickets with flags |
| `torca jobs list` | the [job runs](jobs.md), newest first |

```sh
torca status
torca pause --reason "maintenance"
torca pause host:host-a --for 2h
torca resume host:host-a
torca pause queue:nightly
torca resume queue:nightly
torca resume all
torca intake --dry-run
```

`torca resume` with no scope (or `--all`) lifts every pause, including quota and budget pauses that would
otherwise lift themselves.

### R1: Host offline

`torca status` shows the host's report as stale, or a `host_offline` notice arrives.

1. Nothing has to be done for its jobs: after `lease_timeout_s` (5 minutes by default) they are retried elsewhere,
   if another host serves the route. Otherwise they wait.
2. On the host, as the worker's user, find the cause:

   ```sh
   torca worker check
   journalctl --user -u torca-worker
   ```

   Through the gateway, a failing `gateway` row means a refused token or a wrong address. Disk, load and clock
   guards are described in [Worker hosts](hosts.md); a full disk also sends `disk_pressure`
   ([janitor](janitor.md#archive-and-low-disk-space)). A host left draining shows `draining`; end that with
   `torca worker drain --undrain`.
3. For planned maintenance, [drain](drain.md) first with `torca worker drain --wait`.
4. A host that is gone for good: revoke its tokens, then forget it (it is also forgotten on its own after
   `host_forget_after_s`, 7 days by default; forgetting does not revoke):

   ```sh
   torca hosts token revoke host-a
   torca hosts forget host-a
   ```

   Also revoke any
   forge token and agent login it held.

### R2: Quota

A pause of `account:<provider>/<label>` or `runner:<name>` appears and lifts itself at the reset. No action is
needed; other runners and accounts carry on. `torca status` shows the pause and its end.

A **budget** pause (`reason` `budget`, notice `budget_reached`) is different: it is your own cap. It ends with the
day or month. To let more work through, raise the cap in `torca.toml`, then lift the pause:

```sh
torca status --budgets
torca resume repo:app
```

### R3: Auth expired

**Agent login** (`auth_expired` notice; `status` shows `login-failed`). The ticket goes back to the queue and that
worker takes no more jobs for the runner. On the worker, as `torca`, log in again with the agent's own command (for
[Codex](../plugins/torca-runner-codex/docs/runner-codex.md) and [Gemini](../plugins/torca-runner-gemini/docs/runner-gemini.md), see their pages). For Claude:

```sh
~/.local/share/uv/tools/torca-cli/lib/python3.12/site-packages/claude_agent_sdk/_bundled/claude auth login
torca worker check --probe
```

`--probe` makes one small model call and, if it works, clears the flag. It is safe while the worker runs.

**Worker's forge token** (`auth_expired` and a `repo:<name>` pause that never lifts itself). The pause note says
"has no token" when the worker had none (add `github_token = "file:..."` under `[secrets]` in its `host.toml`), and
"rejected its token" when the forge refused one (replace the token file on the worker). Then `torca resume repo:<name>`
on the Bridge.

**Bridge's forge token** (`gate_failed`, or `torca doctor` fails a `publisher:` check).
Replace it with [`torca connect github --force`](connect-github.md) (the same `--name`), or edit the secret file.
A [GitHub App](github-app.md) has no token to renew; check its installation and key.

**Gateway token** (the worker's `gateway` check fails). Add a new token on the Bridge. On the worker, drain it,
join again with `--force` and the new token (this rewrites `host.toml`, so copy your own keys first), restart the
worker service and undrain. Then revoke the old token by its prefix.

### R4: Stuck ticket

1. `torca ticket show <id>` gives the state, the reason and the run's URL.
2. **It waits in `ready`.** `torca intake --dry-run` names why: a pause, a budget, no host online for its route or
   [sandbox](sandbox.md#requiring-a-sandbox), [overlap with a ticket in flight](landing.md#holding-tickets-that-change-the-same-files).
   A `held` ticket needs
   [approval](#held-tickets).
3. **It is `claimed` or `running` too long.** Find the run, read its logs, and stop it if needed. `--release` queues
   the ticket again:

   ```sh
   torca jobs list --state running
   torca jobs logs <job key>
   torca jobs cancel <job key> --release
   ```

4. **It is `blocked`.** Fix the cause, then `torca ticket requeue <id>` (add `--reset` to clear the failure
   counts).
5. **It is `in_review`.** It waits for its pull request to be merged ([landing](landing.md)); `torca ticket list --state in_review` lists them.

**Nothing starts at all.** Check `torca status` (pauses; is a host accepting; is its report fresh), then
`torca intake --dry-run` and `torca doctor`. On a worker, `torca worker check` shows which check fails.

**One queue starts nothing for hours** (`queue_idle` notice, a warning): see
[ticket queues](ticket-queues.md#when-a-queue-starts-nothing).

**Every ready ticket waits for one that needs a person** (`work_stuck` notice, a warning). No job runs or waits in
Prefect, a fresh host accepts work and has a free slot, no pause of `all` and no outage explains it, and every ready
ticket (those of a paused project left out) has waited longer than `[reconcile] work_stuck_after_s` (30 minutes),
directly or through a chain of `after` and overlap waits, for a **root**: a ticket that is `blocked`, `cancelled` or
`held`. A ready ticket whose prerequisite does not exist, and the lowest ticket of a cycle of waits, are roots too. A
chain that ends at a `claimed` or `running` ticket is not stuck. For the notice a ticket `in_review` counts as a root
too: when nothing has run or changed for that long, its pull request waits for a review or a merge. The notice says how many tickets wait
and lists the 10 roots that hold up the most, each with its project, title, state, how many tickets wait behind it
and the last reason on it (one line), then "and N more". It is sent once per episode: the next one comes only after a
job has started, also across a restart of the Bridge. `torca status` lists the first 5 roots under "Held up by"
(`held_up` and `held_up_total` in `--json`) whenever a ready ticket waits for one, also while other jobs run, and
`torca ticket show` adds the root to the waiting line when it is not the next ticket itself: `waits for ticket 3805
(held up by 3800, blocked)`. What to do with a root:

- **blocked**: read why (`torca ticket show <id>`), fix the cause (base branch, ticket text, a login) and
  `torca ticket requeue <id>`. If its result is good as it is, merge its pull request by hand: the landing step then
  closes it as `done` and the tickets behind it start.
- **in_review**: review its pull request and merge it, or send the ticket back with `torca ticket requeue <id>`.
- **cancelled**: if the work is still wanted, `torca ticket requeue <id>`. If it is not, the tickets behind it must
  stop waiting for it: cancel them too (`torca ticket cancel <id>`), or add them again without it in `after`.
- **held**: approve it (`torca ticket approve <id>`) or cancel it.
- **missing prerequisite** or **cycle**: add the ticket named again with an `after` that names only tickets that
  exist and do not wait for it, and cancel the old one.

**Paused while a run was waiting.** A pause of `all`, a project, a runner or an account: intake starts no new run
for it, and a worker declines a run that was already waiting. This counts as no attempt, decline or infrastructure
failure: the ticket goes back to `ready`, and starts when the pause is lifted.

A pause of one host (`torca pause host:<name>`) is not a [drain](drain.md), but new work stops alike: its running
jobs finish, and within one host check (30 s) its Prefect worker takes no new run, so a waiting run starts on another
host of the route, or stays in its queue until `torca resume host:<name>`. The same holds while any other hard host
check fails with jobs still running (disk, for example). A run that the host took in the seconds before it knew is
declined as paused: it counts nowhere either, and the next run is submitted after `[retry] decline_delay_s`
(default 90 s, ± 30 %), so it never loops fast and never becomes an `infra_failure`. Runs declined by a worker of an
earlier version still count as ordinary declines.

**Same verify failure in several tickets** (a `verify_pause` notice of severity `warning`; nothing is paused). When 3
different tickets of one repository fail verify with the same failing command and the same exit status on the same
base commit, torca sends one notice per repository, base commit and failure. It names the tickets, the command and
the commit. It does not say the base is broken, because torca never ran the command on the base commit: either the
base is broken or each ticket has errors of its own. Other tickets go on and the tickets themselves are handled as
before. To find out, run the command on a clean copy of the base commit, after the repository's own setup or generate
steps (without them a healthy base can fail too). If it fails there, fix the base branch; to hold new work meanwhile,
`torca pause repo:<name>`, then `torca resume repo:<name>` when it is fixed. Only the newest result of each ticket
counts, a verify step that timed out or was killed (out of memory) never counts (that points to an overloaded host, so
look at its `limit` and `timeout_s`), nor does a failure on a branch other than the repository's own `base_branch`
(see [the base](ticket-queues.md#the-base-branch)). The failing command and its status come from the verify result
(`failed_command`, `failed_status`); for a result of an older worker without them they are read from the end of its
verify log. An earlier version paused the repository here: such a `repo:<name>` pause stays until a person runs
`torca resume repo:<name>`, like any manual pause.

**A report that cannot replay its decision** (a `GAP: report … cannot replay the stored decision` flag on the
ticket). The `job.finished` event of the run holds a value this version does not know (a newer Bridge wrote it) or is
damaged; the error names the event and the fields. Nothing more is done for that run and the flow is not retried. Run
the Bridge version that wrote it, or set the ticket's state by hand (`torca ticket requeue <id>`).

**A landing step error `event N (landing.…): field branch is missing`**. A landing event of that ticket lacks its
result branch or base commit, so the step does not act on it; the other tickets go on. Requeue or block the ticket by
hand.

**The forge is down** (`feeder_down`): [nothing is lost or paused](outages.md).

### R5: Restore the Bridge

For a lost disk or a damaged store:

1. Install the same `<ref>` as the backup's, and put the config folder back from `config.tar.gz` (see
   [Restore](#restore)). Re-create keyring entries and secret files kept elsewhere.
2. Stop `bridge run` and the gateway, restore, run `torca bridge apply`, and start them again.
3. **A restored store is older than the world.** Tokens revoked after the backup are valid again: run
   `torca hosts token list` and revoke them again. Tokens added after it are gone: add new ones. Tickets added later
   are missing, and finished ones may show as unfinished.
4. Check with `torca doctor` and `torca status` before you lift any pause.

## Monitoring

Pick one way to collect [`torca metrics`](metrics.md):

- the node_exporter **textfile collector**: a timer runs `torca metrics --textfile <file>`
  ([units](metrics.md#systemd-timer-for-the-textfile-collector)). Alert on the file's age;
- the gateway's **`/metrics`**, with a scraper token and TLS in front
  ([scraping](metrics.md#scraping-the-gateway)).

Alert on `torca_up` being 0, `torca_hosts{state="stale"}`, blocked tickets in `torca_tickets` and, if a route must
stay served, `torca_host_free_slots`. Turn on a notification channel
([webhook](notify-webhook.md), [ntfy](notify-ntfy.md), [Slack](notify-slack.md), [email](notify-smtp.md)), and run
`torca doctor` after every change.

For other tools and audits, [event sinks](event-sinks.md) push events as they happen, and
[`torca events export`](upgrade.md#exporting-the-history) prints the history:

```sh
torca metrics
torca events export --since 7d
```

### When a pass is slow

`torca web run` and the reconcile pass time each pass and each of its parts. A pass that is too slow logs one
warning with its time and its three slowest parts, by name only:

```text
slow pass: 21.2 s of a 30 s interval; ticket_text 18.0 s, ticket 1.0 s, run 0.7 s
slow reconcile pass: 24.3 s (limit 20 s); step landing_act 19.1 s, pull_requests 3.0 s, leases 0.8 s
```

- **`torca web run`** warns when collecting takes more than half of the push interval the service set. A
  connector that keeps going over its interval sends late, and the web app shows its Bridge and workers as offline.
  The parts are the collectors (the record kinds). After a warning, the next one comes only after an hour, or when
  a pass takes twice as long as the one last warned about.
- **Reconcile** warns when a pass takes more than 20 seconds. The parts are its checks (`pauses`, `runs`,
  `leases`, `cancelled`, `pending`, `tickets`, `claims`, `pull_requests`, `merged`, `host_notices`)
  and its extra steps (`step <name>`); a check or step that failed or was skipped is timed too. `torca bridge run`
  runs each pass in a new process, so every slow pass warns: there is no hour between them.

With the log at debug level, every pass logs its time and slowest parts, so you can see a creep before it warns.

What to look at: the slowest part first. A collector or step that grew with the data (more tickets, events or
runs) points at a store or `torca.db` that needs a look (`torca doctor`, its size, a backup and restore); one that
waits on the network points at Prefect, GitHub or the service. Compare with the log of the days before: the
warning says how slow, the debug lines say since when.

## Held tickets

A `held` ticket is in the queue but does not run until a person approves it. Use it for tickets written in bulk, by
you or by a program, that someone should read first.

```sh
torca ticket add "Add CSV export" --repo api --held
echo '{"title": "Document the export", "repo": "api", "held": true}' | torca ticket add --json -
torca ticket list --state held
torca ticket show 1             # read it before you approve it
torca ticket approve 1 2        # lists the tickets and asks once
torca ticket approve 1 2 --yes  # required when not on a terminal
```

`approve` makes `held` tickets `ready`. Any other ID is reported and skipped, and the exit code is then 7. To reject a
held ticket, use `torca ticket cancel <id>`. A cancelled ticket that is requeued becomes `ready` without approval.
Adding a ticket with an `external_ref` that already exists changes nothing, so `--held` does not hold it.

`torca ticket hold <id>...` holds `ready` tickets again; `approve` undoes it. A `claimed`, `running` or `in_review`
ticket was already started and is skipped: stop it with `torca ticket cancel <id>`. A ticket that is held already is
listed as `unchanged` and nothing is recorded. To change a ticket's priority or its place in the line instead, see
[Priority and place in line](queues.md#priority-and-place-in-line).

## Changed files

`torca ticket show <id> --json` has `changed_files`: the files that the latest reported run's pushed commit changed
since the commit its clone started from, sorted. A renamed file appears under both names. The list is empty when that
run pushed no commit, or ran on a worker older than this field. It holds at most 500 entries; a longer list is cut and
ends with `…`.

## Upgrade

Upgrade the **Bridge first, then the workers one at a time**. What a restart does to a running job:

- **Restarting `bridge run` is safe.** Running jobs carry on and their results are recorded once it is back.
- **Restarting a worker (its Watchkeeper) loses its running jobs.** So drain a worker before you touch it. A lost
  run is recorded as `infra_failure` and retried after a back-off; it counts towards the ticket's limit.

### 1. The Bridge

If your configuration has a Codex, Gemini or `shell` runner, add its [package](runner-plugins.md) with `--with` to every
`uv tool install` below: `--force` drops the packages that you do not name.

[`torca bridge upgrade`](upgrade.md) takes a backup, migrates the store and runs `torca bridge apply`; note the
backup path it prints. It refuses to run while `bridge run` holds its lock. Stop the gateway too (leave out its
lines if you run none), and keep the Prefect server running:

```sh
systemctl --user stop torca-bridge.service torca-gateway.service
uv tool install --force --python 3.12 'torca-cli'
torca bridge upgrade --dry-run
torca bridge upgrade
systemctl --user start torca-bridge.service torca-gateway.service
torca status
```

If you started with `torca up`, `torca down` also stops the worker on that machine, so drain it first
(`torca worker drain --wait`), and `torca up` again afterwards (then `torca worker drain --undrain`).

Upgrade the Prefect server only within the range torca supports (`>=3.9.8,<3.10`). Coming from a release with one
queue per route, read [queues](queues.md#upgrading-from-a-release-with-bare-route-queues).

### 2. The workers, one at a time

On a host with the [worker service](worker-service.md), as the worker's user (on Linux with `XDG_RUNTIME_DIR` set
as for the install):

```sh
torca worker upgrade --version <version>
```

It drains, installs, checks and restarts, and **rolls back by itself** if the new version fails its checks
([worker-upgrade.md](worker-upgrade.md)). Without the service (the WSL2 scheduled task, tmux), do it by hand:

```sh
torca worker drain --wait
uv tool install --force --python 3.12 'torca-cli[claude]'
torca worker check
pkill -f 'torca worker run'        # the scheduled task starts it again within five minutes
torca worker drain --undrain
```

Check `torca status` on the Bridge before you start the next host.

### Roll back

Keep the same order: the Bridge first, because its `min_worker_version` must drop before
`torca worker upgrade` accepts the older version.

1. Stop `bridge run` and the gateway, and install the previous `<ref>`.
2. If the newer version changed `torca.db`, [restore](#restore) the backup taken by the upgrade (read
   [R5](#r5-restore-the-bridge) for what a restore undoes).
3. Run `torca bridge apply` with the old version, then start the services.
4. Take the workers back one at a time, as above, with the previous version.

### Minimum worker version

`torca bridge apply` publishes the oldest torca a worker may run (`min_worker_version` in the Prefect variable
`torca_install`). It follows from the features the configuration uses. The apply plan shows `min_worker_version <old> -> <new>` when the value changes.

A worker checks it at `worker join`, at `worker check` (the row `version`) and, from the Release 2 Watchkeeper on,
once a minute while it runs. A worker that is too old takes no new jobs from that minute on (the `hold` file), stops
its Prefect worker child once nothing it took is still starting or running, and reports the failed host check
`version` with the reason in its host report at once, also while the child still waits: `torca status` on the Bridge shows the
host as ``too old: <its version> < <minimum>; run `torca worker upgrade` ``, and `torca worker check` on it fails with
the same command. Jobs already running carry on. Upgrade the worker as above; it
starts the child again once the check passes. If Prefect cannot be reached, the worker keeps its last verdict. Workers
older than this check never stop by themselves; drain and upgrade them by hand.

So after a Bridge upgrade that raises the minimum, old workers take no new jobs until you upgrade them.

## Security limits

The [security guide](security.md) has the trust boundaries, secrets, sandbox modes, forge token scopes and the
handling of untrusted text. The limits to know before you add a worker:

- The agent can run **any command as the worker's user**, and can read what that user can read, including its agent
  login and its torca or forge tokens. A sandbox limits writing, not reading or the network.
- Only let people you trust add tickets, and only build repositories you trust.
- Give each worker its own user without sudo, its own tokens and `allowed_repos`; protect base branches on the
  forge; never expose the Prefect server.
- Without a configured identity git invents one from the user and host name, so set `[defaults.git]` to an address
  you are happy to publish ([commit identity](configuration.md#commit-identity)). torca refuses to push commits by
  any other e-mail.
