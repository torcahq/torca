# Operating torca (Release 1)

How to set up a **Bridge** (the always-on machine that holds the queue), a **Linux worker** and a **WSL2 worker**,
and how to run them. Every configuration key is listed in [configuration.md](configuration.md).

Read [Security limits](#security-limits) before you add a worker.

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
uv tool install --python 3.12 'torca @ git+https://github.com/torcahq/torca@<ref>'
torca up                          # the server listens on 127.0.0.1:4210
torca down                        # stops what `torca up` started
```

What `torca up` does, in order:

1. If `~/.config/torca/torca.toml` is missing, it writes a minimal one: a new installation id and `[prefect] api_url`
   for the address the server listens on. It never edits an existing file: if that file's `api_url` disagrees with
   `--bind`, it says so and exits with code 2. Without `--bind`, the address comes from the existing `api_url`.
2. It starts the Prefect server (SQLite and logs in `~/.local/share/torca/prefect/`), unless one of torca's is
   already running and healthy, or `--external URL` names a server you run yourself.
3. It runs `torca bridge apply`.
4. It starts `torca bridge run`, unless a Bridge is already running, and then `torca worker run`, unless
   `--no-worker` is given or a worker is already running. Their logs and pid files are `bridge.log`, `bridge.pid`,
   `worker.log` and `worker.pid` in `~/.local/state/torca/`. The worker reads `host.toml`; without one it uses the
   default address `http://127.0.0.1:4210/api`, so with another `--bind` run `torca worker join <url> --no-service`
   first.
5. It prints the dashboard address (`[prefect] ui_url`, else the server's address) and the `torca worker join` line
   for other machines.

Every process gets torca's own Prefect settings: no `PREFECT_*` variable or Prefect profile of yours reaches it.

| Option | Meaning |
|---|---|
| `--bind HOST:PORT` | where the server listens (default `127.0.0.1:4210`). Another host than loopback lets workers on other machines in; read [Security limits](#security-limits) first |
| `--external URL` | use this Prefect server and start none; `torca down` leaves it alone |
| `--no-worker` | start no worker on this machine |
| `--foreground` | keep the server, the Bridge and the worker attached to the terminal and stop them on Ctrl-C (for macOS and tmux) |

`torca down` stops the worker, the Bridge and the server that `torca up` started, in that order: SIGTERM, then
SIGKILL after 20 seconds. It only signals the processes its pid files name, so a Bridge or worker you started
another way (a systemd unit, for example) keeps running. It is safe to run again.

`torca up` does not install services; for a Bridge that survives a reboot use the units below.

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
uv tool install --python 3.12 'torca @ git+https://github.com/torcahq/torca@<ref>'
```

Write `~/.config/torca/torca.toml`. A minimal one:

```toml
[prefect]
api_url = "http://127.0.0.1:4210/api"     # or http://<private-address>:4210/api, as in the unit

[publishers.github]
type       = "github"
read_token = "file:~/.config/torca/secrets/github_read_token"

[projects.api]
repo      = "https://github.com/example-org/api.git"
publisher = "github"

[projects.api.verify]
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

Add a first ticket once a worker is up:

```sh
torca ticket add "Add CSV export to the reports page" --repo api --body "Export the visible rows as CSV."
torca status
torca ticket show 1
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

For every [torca repos](repos.md) entry in `<data dir>/repos` that has result branches, the backup also holds
`repos/<entry>.bundle`: a git bundle of those branches and the base branch, listed in `manifest.json` like the other
files. Entries without result branches are skipped, and a bundle that cannot be written fails the whole backup.
`torca restore` does not unpack bundles; after restoring, it prints one `git fetch` command per bundle, to run in a
fresh entry.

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

The worker runs the agent with no sandbox, so **its Linux user is the only boundary**. Give it a dedicated user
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
uv tool install --python 3.12 'torca[claude] @ git+https://github.com/torcahq/torca@<ref>'
~/.local/share/uv/tools/torca/lib/python3.12/site-packages/claude_agent_sdk/_bundled/claude auth login
```

Join the pool. `join` writes `~/.config/torca/host.toml`, checks the machine and prints how to start the worker. It
refuses to replace an existing `host.toml` without `--force` (which rewrites the file, so re-add your own keys).

```sh
torca worker join http://<private-address>:4210 --no-service --name host-a \
  --scratch ~/torca-jobs --limit 2
```

Add the worker's token (see [Tokens](#tokens)) and your limits to `host.toml`:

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

`worker join` and `worker check` also warn (`code_store`) when this host cannot reach torca repos on the Bridge: they
run `git ls-remote` over SSH (with `host.toml` `[repos]`, 10 s timeout) on every `allowed_repos` entry that is an
`ssh://` URL with `/repos/` in its path and `.git` at the end. Other forms, such as `host:repos/app.git`, are not
checked. It tests read access only, not a push. See [Git over SSH for torca repos](repos-ssh.md) for the key and
`known_hosts`.

Capabilities are declared with `--capability` (repeatable) and matched against a route's `requires`. A worker needs a
`torca.toml` of its own only if the Bridge changes `[prefect].pool` or `[reconcile].lease_timeout_s`.

### The user unit

```sh
mkdir -p ~/.config/systemd/user
curl -fsSL -o ~/.config/systemd/user/torca-worker.service \
  https://raw.githubusercontent.com/torcahq/torca/<ref>/docs/examples/systemd/torca-worker.service
exit
```

Back as the administrator (linger is already on):

```sh
sudo -iu torca env XDG_RUNTIME_DIR=/run/user/$(id -u torca) systemctl --user daemon-reload
sudo -iu torca env XDG_RUNTIME_DIR=/run/user/$(id -u torca) systemctl --user enable --now torca-worker.service
```

A systemd user service has a short `PATH`. If your verify commands need tools in the user's home (uv, bun and so
on), add `Environment=PATH=%h/.local/bin:/usr/local/bin:/usr/bin:/bin` under `[Service]`.

`torca status` on the Bridge should now list the host as accepting.

## WSL2 worker

A WSL2 worker is set up like a Linux worker, inside the distribution, with the differences below. It needs no
systemd unit: a Windows scheduled task keeps it running.

Create the `torca` user, install, log in and join as for a Linux worker (skip the linger and unit steps). Then:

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

Secrets are never written into a configuration file, only references to them: `file:PATH` or `env:NAME`. Prefer
`file:`, because services do not inherit your shell's variables. A secret file must be owned by the user that reads
it and have mode 0600 (or 0400), or torca refuses it.

```sh
mkdir -p ~/.config/torca/secrets && chmod 700 ~/.config/torca/secrets
(umask 077; cat > ~/.config/torca/secrets/github_token)   # paste the token, Enter, Ctrl-D
```

On the Bridge, do the same with the file name `github_read_token`.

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
[projects.api]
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
| `config` | `torca.toml` and `projects/*.toml` load and validate | fail; no other check runs |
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

Run these on the Bridge unless said otherwise.

| Command | What it does |
|---|---|
| `torca status` | pauses, queues, every unfinished job and the hosts |
| `torca pause` | stop new work; running jobs finish |
| `torca resume all` | lift the pause made by `torca pause` |
| `torca intake --dry-run` | why each waiting ticket is not starting |
| `torca intake --now` | run a dispatcher pass now |
| `torca ticket list --attention` | blocked tickets and tickets with flags |

```sh
torca status
torca pause --reason "maintenance"
torca pause host:host-a --for 2h
torca resume host:host-a
torca resume all
torca intake --dry-run
```

`torca resume` with no scope lifts **every** pause, including quota pauses that would otherwise lift themselves.

**Nothing starts.** Look at `torca status` (pauses; is a host accepting; is its report fresh), then
`torca intake --dry-run`. A route with no matching host online simply waits. On a worker, `torca worker check` shows
which check fails; its log is `journalctl --user -u torca-worker`.

**Paused while a run was waiting.** A worker declines that run because of the pause. This counts as no attempt,
decline or infrastructure failure: the ticket goes back to `ready`, `torca ticket show` says why it is waiting
(for example `waiting: project paused`), and it starts when the pause is lifted.

**Quota pause.** A `runner:claude` pause appears and lifts itself at the reset. No action needed.

**Expired Claude login** (`auth_expired` notice; `status` shows `login-failed`). The ticket goes back to the queue
and that worker takes no more jobs for the runner. On the worker, as `torca`:

```sh
~/.local/share/uv/tools/torca/lib/python3.12/site-packages/claude_agent_sdk/_bundled/claude auth login
torca worker check --probe
```

`--probe` makes one small model call and, if it works, clears the flag. It is safe while the worker runs.

**Broken base branch** (`verify_pause` notice and a `project:<name>` pause that never lifts itself). When 3 different
tickets of one project fail verify with the same failing command on the same base commit, torca pauses the project:
the base is the problem, not the tickets. The tickets themselves are handled as usual. Fix the base branch, then
`torca resume project:<name>`. Only each ticket's newest run counts, so requeue the affected tickets after the fix.

**Rejected GitHub token** (`auth_expired` notice and a `project:<name>` pause that never lifts itself). Replace the
token file on the worker, then `torca resume project:<name>` on the Bridge.

**A blocked ticket.** `torca ticket show <id>` gives the reason and the run's URL. Fix it, then
`torca ticket requeue <id>` (add `--reset` to clear the failure counts).

**A worker is gone.** Nothing to do: after `lease_timeout_s` (5 minutes by default) its jobs are retried elsewhere.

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

## Changed files

`torca ticket show <id> --json` has `changed_files`: the files that the latest reported run's pushed commit changed
since the commit its clone started from, sorted. A renamed file appears under both names. The list is empty when that
run pushed no commit, or ran on a worker older than this field. It holds at most 500 entries; a longer list is cut and
ends with `…`.

## Upgrade

What a restart does to a running job:

- **Restarting `bridge run` is safe.** Running jobs carry on and their results are recorded once it is back.
- **Restarting a worker (its Watchkeeper) loses its running jobs.** Under systemd they stop with the unit. Started
  in the foreground (the WSL2 task), they are killed when the new Watchkeeper starts. Either way the Bridge records
  `infra_failure` after about two minutes and retries after a back-off (1, 5, then 15 minutes). Each loss counts
  towards the ticket's limit, so a ticket can end `blocked`.

On a host with a worker service, `torca worker upgrade` does step 2 for you and rolls back by itself if the new
version fails its checks; see [Upgrading a worker](worker-upgrade.md).

So drain first:

1. On the Bridge: `torca pause --reason upgrade`, then wait until `torca status` shows no running job.
2. On each worker, as `torca`:

   ```sh
   uv tool install --force --python 3.12 'torca[claude] @ git+https://github.com/torcahq/torca@<ref>'
   ```

   Linux: restart the unit (`systemctl --user restart torca-worker.service`, with `XDG_RUNTIME_DIR` as above).
   WSL2: `pkill -f 'torca worker run'`; the scheduled task starts it again within five minutes.
3. On the Bridge, run `torca backup` (see [Backup](#backup)), then:

   ```sh
   uv tool install --force --python 3.12 'torca @ git+https://github.com/torcahq/torca@<ref>'
   systemctl --user restart torca-bridge.service
   torca resume all
   torca status
   ```

To roll back, install the previous `<ref>` the same way and, if the newer version changed `torca.db`, restore the
backup with `torca restore` (see [Restore](#restore)) while `bridge run` is stopped. Upgrade the Prefect server only within the range torca supports
(`>=3.9.8,<3.10`).

### Minimum worker version

`torca bridge apply` publishes the oldest torca a worker may run (`min_worker_version` in the Prefect variable
`torca_install`). It follows from the features the configuration uses: a project with a `type = "repos"` publisher
needs `0.2.0`. The apply plan shows `min_worker_version <old> -> <new>` when the value changes.

A worker checks it at `worker join`, at `worker check` and, from the Release 2 Watchkeeper on, once a minute while it
runs. A worker that is too old stops its Prefect worker child, so it takes no new jobs, and reports the failed host
check `version` with the reason in its host report. Jobs already running carry on. Upgrade the worker as above; it
starts the child again once the check passes. If Prefect cannot be reached, the worker keeps its last verdict. Workers
older than this check never stop by themselves; drain and upgrade them by hand.

## Security limits

Release 1 has **no sandbox** (it is planned for Release 2). Know what that means:

- The runner's `permission_mode` defaults to `bypassPermissions`: the agent can run **any command as the worker's
  user** without asking.
- With `credentials = "host_login"` (the default) the agent runs with that user's real home. It can read everything
  there, **including the Claude login and the worker's GitHub token file**. torca keeps tokens out of the agent's
  environment, but not out of its reach.
- Ticket text and repository content can contain instructions that steer the agent. Only let people you trust add
  tickets, and only build repositories you trust.
- Without a configured identity git invents one from the user and host name, and an agent may copy an address it
  finds in the repository's history; merge commits keep every agent commit in the public history. So torca sets the
  [commit identity](configuration.md#commit-identity) in every clone and refuses to push commits by any other
  e-mail. Set `[defaults.git]` to an address you are happy to publish.

To restrict the agent, set the mode per runner in the **Bridge's** `torca.toml`:

```toml
[runners.claude]
permission_mode = "acceptEdits"    # passed to the Claude Agent SDK
```

Nobody is there to answer a permission prompt, so a stricter mode makes the agent's denied tool calls fail; jobs
that need to run commands may then not finish. It limits the agent's tools, not the verify commands, and it is not a
sandbox.

What helps in Release 1: the dedicated user without sudo, a fine-grained token limited to the repositories of that
worker, `allowed_repos`, branch protection, a private network for the Prefect server, and no other secrets on the
worker.
