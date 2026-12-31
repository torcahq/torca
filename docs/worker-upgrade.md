# Upgrading a worker

`torca worker upgrade` upgrades the torca of one worker host and goes back to the previous version by itself if the
new one fails its checks. Run it on the host, as the worker's user, one host at a time:

```sh
torca worker upgrade --version 0.3.0
torca worker upgrade                    # the newest release (installs from a package index only)
torca --json worker upgrade --version 0.3.0
```

It needs the worker service of [`torca worker service install`](worker-service.md). Without one it changes nothing
and prints the steps to do by hand. It installs the package `torca-cli`, which starts at 1.10: a `--version` before 1.10 is refused with the commands to do it
by hand, and a host that still has the old package `torca` gets the commands to move it
([Moving to 1.10](upgrade.md#moving-to-110)). It also refuses a `--version` lower than the Bridge's `min_worker_version`
(set by `torca bridge apply`), so the Bridge must be reachable.

## Steps

Each step prints one line (`<step>: ok` or `<step>: FAILED` and why):

1. **record**: the installed version goes into `versions.json` in the state folder, with the target; the result is
   added when the upgrade ends.
2. **drain**: as `torca worker drain --wait` ([Drain a host](drain.md)); `--timeout` (default `2h`) limits the wait.
   If the jobs do not finish in time, nothing is installed and the drain is undone.
3. **install**: `uv tool install --force` with the source of the current install: the same package index, or the
   same git repository at the tag `v<version>`, with the same extras, Python version and `--with` packages. A
   torca installed from a folder (`uv tool install --editable .`) cannot be upgraded this way.
4. **check**: `torca worker check` of the newly installed command (the path in uv's receipt, not the `torca` that
   runs the upgrade); it passes when it exits 0 and the new version is not lower than the Bridge's minimum.
5. **rollback**, only if the install or the check failed: the recorded version is installed again, from exactly the
   source it came from, and checked again.
6. **restart**: `systemctl --user restart torca-worker.service`, or `launchctl kickstart -k
   gui/<uid>/com.torcahq.torca.worker` on macOS, so the Watchkeeper runs the installed code. No job runs at this
   point.
7. **undrain**: the host takes jobs again. A host that was draining before the upgrade stays draining.

| End | Exit code | Host |
|---|---|---|
| The new version runs | 0 | takes jobs |
| Already at `--version` | 0 | unchanged, not drained |
| Rolled back | 4 | runs the previous version and takes jobs |
| The previous version cannot be installed again either | 4 | stays drained, the service is not restarted |
| Refused (no service, version below the minimum, not installed with `uv tool`) | 5 | unchanged |
| The Bridge cannot be reached | 3 | unchanged |

Step details (printed and in `--json`) leave out the `user:password@` part of index and git URLs, and known
secrets are redacted.

After a failed rollback, install a working version by hand, then run `torca worker check`, restart the service and
`torca worker drain --undrain`.
