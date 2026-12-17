# Sandboxing jobs

Jobs run the agent with `bypassPermissions`. Without a sandbox, the boundary is the worker's user: the agent can
write anywhere that user can. SPEC §10.3 adds two optional layers on Linux, which can be used alone or together:

| Mode | What it adds |
|---|---|
| `none` | nothing (the default) |
| `bwrap` | [bubblewrap](https://github.com/containers/bubblewrap): the file system is read-only except the workspace, the job's tmp and chosen binds |
| `systemd` | a transient `systemd-run --user --scope` with memory, CPU and task limits |
| `bwrap+systemd` | both: `systemd-run … -- bwrap … -- <job>`, so the limits also cover bwrap |

The command lines are built by `torca.host.sandbox`. Jobs do not use them yet; host configuration and `min_sandbox`
come in a later release.

## bwrap

For a job directory `/srv/torca/jobs/app-12` (see the layout in `torca.host.workspace`) the wrapper is:

```sh
bwrap \
  --ro-bind / / --dev /dev --proc /proc --tmpfs /tmp \
  --bind /srv/torca/jobs/app-12/home /srv/torca/jobs/app-12/home \
  --bind /srv/torca/jobs/app-12/repo /srv/torca/jobs/app-12/repo \
  --bind /srv/torca/jobs/app-12/tmp /srv/torca/jobs/app-12/tmp \
  --unshare-pid --die-with-parent --new-session \
  -- <job argv>
```

Here `home/` is a writable `Bind`, `repo/` the workspace and `tmp/` the job tmp.

- Every path is visible at the same path inside the sandbox.
- `/tmp` is a fresh, empty tmpfs; use the job's tmp (`TMPDIR`) for files that must survive.
- The network is shared, because the agent needs its API. The PID namespace is new, so the job cannot see or signal
  other processes, and the sandbox ends when the worker does.
- Extra binds come before the workspace and the job tmp. A later mount covers an earlier one, so a bind of a parent
  directory can never hide the workspace.

A plan is refused (`SandboxError`) when:

- a path is relative or does not exist;
- a bind is the workspace or the job tmp or lies inside one of them (it would shadow part of it), also when it gets
  there through a symlink or `..`;
- a writable path (a writable bind, the workspace or the job tmp) is `/`, `$HOME` or a parent of `$HOME`, because it
  would undo the sandbox. Read-only binds of these are allowed, as are writable directories inside `$HOME`.

`bwrap_works()` runs `true` once under the same options and returns `(False, reason)` when that fails. The usual
reasons are that bwrap is not installed or that unprivileged user namespaces are disabled (for example
`kernel.unprivileged_userns_clone=0`, or an AppArmor policy that restricts them on Ubuntu 24.04 and later).

## systemd

```sh
systemd-run --user --scope --quiet --collect \
  -p MemoryMax=4G -p CPUQuota=200% -p TasksMax=512 \
  --unit=torca-job-app-12 -- <job argv>
```

Unset limits are left out. `memory_max` is a systemd size (`512M`, `4G`, `50%`, `infinity`), `cpu_quota` a percentage
of one CPU (`200%` is two CPUs) and `tasks_max` a positive number.

`systemd_user_works()` starts an empty scope and returns `(False, reason)` when that fails, usually because there is no
user session bus (no login session and no `loginctl enable-linger`) or systemd is not running (WSL without
`systemd=true`). Limits only take effect when the `memory`, `cpu` and `pids` controllers are delegated to the user
manager, which is the default on current distributions.
