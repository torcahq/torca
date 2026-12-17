# WSL2 worker

A WSL2 distribution joins the pool as a Linux worker. This page covers what differs; the common steps (a dedicated
user, install, agent login, tokens) are in [Operations](../operations.md#linux-worker). Windows without WSL2 is not
supported.

torca detects WSL from `/proc/sys/kernel/osrelease` and adds the capability `wsl`.

## Set up the distribution

Create the `torca` user, install, log in and join as for a Linux worker, but skip the linger and unit steps. Then:

- `--limit` is **required** on WSL2: a default based on the core count can exhaust the distribution's memory.
- Keep scratch (the job folders) on the Linux file system, for example `~/torca-jobs`, never under `/mnt/c`.

```sh
torca worker join http://<private-address>:4210 --no-service --name host-b \
  --scratch ~/torca-jobs --limit 4
```

Add the guards to `host.toml`. `extra_disk_paths` also watches the Windows drive, which holds the distribution's
virtual disk (use the drive that holds it if that is not `C:`).

```toml
[guards]
min_free_ram_gb  = 14          # tune to your machine
min_free_disk_gb = 60
extra_disk_paths = ["/mnt/c"]
```

## `/etc/wsl.conf`

By default every WSL user can read the Windows drives and start Windows programs as the signed-in Windows user, so a
separate Linux user does not by itself protect Windows. Set this, then run `wsl --shutdown` in Windows:

```ini
[automount]
options = "metadata,umask=077"

[interop]
enabled = false
appendWindowsPath = false
```

`umask=077` leaves the drive to the default user; the disk guard still reads its free space. Check that anything else
you run in the distribution, for example Docker Desktop's integration, still works, and verify as `torca` that
`ls /mnt/c/Users` is denied.

## Keep the worker running

WSL stops a distribution with nothing running in the foreground, also when a systemd service runs in it. One Windows
scheduled task at logon therefore runs the worker in the foreground, in effect
`wsl.exe -d <distro> -- torca worker run`: it is both the keep-alive and the supervisor. `<distro>` is the name that
`wsl.exe -l` lists. The task runs it through a small script, so that `~/.local/bin` is on the `PATH` and the
distribution stays up while torca is not set up yet.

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
the Bridge notices the lost host and runs them again from the start.

### With systemd instead

[`torca worker service install`](../worker-service.md) also works under WSL2, if the distribution runs systemd. Add
to `/etc/wsl.conf`, then run `wsl --shutdown`:

```ini
[boot]
systemd=true
```

The service does not keep the distribution alive: keep the scheduled task, and make `run.sh` only
`exec sleep infinity`. Do not run both `torca worker run` and the service; a machine runs one worker.

## Check

```sh
torca worker check
torca worker check --probe
```

Then `torca status` on the Bridge should list the host as accepting.
