# Remote CLI

Run `torca` on your workstation and have the command run on the Bridge over SSH. There is no extra daemon.

```sh
torca --on=bridge status
torca --on=user@bridge ticket add "Fix the login page" --repo app -F story.md

export TORCA_BRIDGE=ssh://bridge.example.internal
torca ticket list --json
```

`--on HOST` (or `--on=HOST`) goes before the command name and wins over `TORCA_BRIDGE`. `HOST` is anything `ssh` accepts as a
destination, such as a name from your SSH config. `TORCA_BRIDGE` must be `ssh://<host>` or `ssh://<user>@<host>`; put a
port in your SSH config.

## Requirements

- An `ssh` client on the workstation and a login that needs no prompt (a key in your agent, and a known host key).
  torca runs `ssh -o BatchMode=yes`, so it never asks for a password.
- `torca` on the Bridge, found by its non-interactive shell (see below).

## What happens

torca runs `ssh -o BatchMode=yes HOST -- torca ARGS…`, with every argument quoted for a POSIX shell. stdin,
stdout, stderr and the exit code are those of the remote command, so `--json` output is unchanged. `ssh` itself
exits 255 when it cannot connect.

`-h`, `--help`, `-v`, `-V`, `--version` given to `torca` itself, and `torca version`, are answered by the
workstation and do not go to the Bridge. (`torca --on HOST version` asks the Bridge.)

The configuration and environment used are the Bridge's: variables such as `TORCA_CONFIG` are not sent.

## Local files

A readable local file given to `-F`/`--body-file` (or `--from`, on commands that have it) is sent on stdin, and
the Bridge reads it as `-`. A path that is not a readable local file is passed on as it is and read on the Bridge.
Only one file can be sent, and not together with another `-`.

Other paths, such as `torca backup --to DIR` or `torca restore DIR`, are paths on the Bridge.

## Commands that do not run remotely

These are refused with exit code 2: `worker …`, `up`, `down`, `dev …`, and the options `--config` and
`--host-config`. Run them on the machine they are about.

## "command not found"

A non-interactive SSH shell often has a shorter `PATH` than your login shell. Set `TORCA_REMOTE_CMD` to the full
path of `torca` on the Bridge, or run it through a login shell:

```sh
export TORCA_REMOTE_CMD=/full/path/to/torca
# or
export TORCA_REMOTE_CMD='bash -lc '\''torca "$@"'\'' torca'
```

`TORCA_REMOTE_CMD` is put into the remote command line as written, so the Bridge's shell interprets it. The plain
`bash -lc torca` does not work: bash would drop the arguments.

Do not set `TORCA_BRIDGE` on the Bridge itself, or it would connect onwards again.
