# The worker as a service

After `torca worker join`, one command keeps the worker running. Run it as the worker's own user, from a shell whose
`PATH` has the tools your jobs need.

```sh
torca worker service install --dry-run     # shows the file and the commands, changes nothing
torca worker service install
```

| Platform | What is written | How it starts |
|---|---|---|
| Linux, WSL2 | `~/.config/systemd/user/torca-worker.service` | `systemctl --user daemon-reload` and `enable --now` |
| macOS | `~/Library/LaunchAgents/com.torcahq.torca.worker.plist` | `launchctl bootstrap gui/<uid>` |

The file holds the absolute path of the `torca` command, the current `PATH`, the `TORCA_*_DIR` and `XDG_*_HOME`
folder variables that are set, and `--config` or `--host-config` if you gave them (or `TORCA_CONFIG`,
`TORCA_HOST_CONFIG`). No other variable is copied, so keep tokens in `file:` secrets. It replaces a unit of the same
name that you wrote by hand. Run `install` again after any of these change. If the unit changed while the worker was
running, the command tells you how to restart it; a restart loses running jobs. On macOS a changed LaunchAgent is
reloaded at once, which restarts the worker.

Stop any worker you started another way first (`torca down`, tmux): a machine runs one worker.

**Linux and WSL2.** A user service stops at logout unless linger is on; `install` prints the
`sudo loginctl enable-linger <user>` command when it is off. WSL2 needs systemd: put `systemd=true` under `[boot]` in
`/etc/wsl.conf`, then run `wsl --shutdown` in Windows. Logs: `journalctl --user -u torca-worker`.

**macOS.** A LaunchAgent runs while you are logged in. `--keep-awake` runs the worker under `caffeinate -s`, which
keeps a Mac on AC power from sleeping. The log is `worker-service.log` in the state folder
(`~/.local/state/torca/`).

## Remove it

```sh
torca worker service uninstall             # stop, disable and remove the service
torca worker service uninstall --purge     # also remove this host's files and report
```

`--purge` also removes `host.toml`, the whole state folder and the `torca_host_<name>` variable on the Bridge. It
asks first; `--yes` skips the question. Job folders, the installed `torca` and your logins stay.

A purge is refused while something uses the state folder. Stop a worker you started another way (`torca down`, tmux, a
scheduled task) first; the service itself may already be removed by then, so repeat the command. On a machine that also
runs the Bridge, the state folder is shared with it: run `torca down` or stop the Bridge service before a purge.
If the Bridge cannot be reached, the local files are still removed, the command exits with code 7 and you delete the
variable on the Bridge.
