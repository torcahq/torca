# macOS worker

A Mac joins the pool as a worker that runs under your login as a LaunchAgent. The Bridge is set up as in
[Operations](../operations.md#bridge).

## What torca reads

| Fact | Source |
|---|---|
| CPUs, architecture, memory | `sysctl` (`hw.logicalcpu`, `hw.machine`, `hw.memsize`) |
| Free memory (`min_free_ram_gb`) | `vm_stat`: free plus inactive pages |

The host publishes `os:darwin` and, on Apple silicon, `arch:arm64` (Linux on ARM says `aarch64`), so match these
names in a route's `requires`. The [sandbox modes](../sandbox.md) are Linux only, so keep `[sandbox] mode` at
`none`: the macOS user is then the only boundary around the agent. Use a dedicated standard (non-administrator)
account for the worker.

**Full Disk Access is not needed.** Keep scratch in that user's home, outside `Desktop`, `Documents` and
`Downloads`, which macOS protects.

## Set up

Log in to the Mac as the worker's user. Install [uv](https://docs.astral.sh/uv/) and git, then torca:

```sh
uv tool install --python 3.12 'torca-cli[claude] @ git+https://github.com/torcahq/torca@<ref>'
```

**Agent logins are per user.** Log in as the worker's user, for each agent it runs:
[Claude](../operations.md#install-and-join) (`claude auth login`; the login is kept in that user's Keychain),
[Codex](../../plugins/torca-runner-codex/docs/runner-codex.md) (`codex login`) or [Gemini](../../plugins/torca-runner-gemini/docs/runner-gemini.md). Do it in a session on the Mac's
desktop: the Keychain is usually locked in an SSH session.

Join the pool, then add the worker's [token](../operations.md#tokens) to `host.toml`:

```sh
torca worker join http://<private-address>:4210 --no-service --name host-c \
  --scratch ~/torca-jobs --limit 2
torca worker check
torca worker check --probe
```

## Run it as a service

```sh
torca worker service install --keep-awake --dry-run   # shows the file, changes nothing
torca worker service install --keep-awake
```

`--keep-awake` runs the worker under `caffeinate -s`, which keeps a Mac on AC power from sleeping; on battery it
still sleeps. A LaunchAgent runs only while that user is logged in, so after a restart, log in again (or turn on
automatic login, which weakens the Mac's security). The log is `~/.local/state/torca/worker-service.log`. See
[The worker as a service](../worker-service.md) for what is written and how to remove it.

`torca status` on the Bridge should then list the host as accepting.
