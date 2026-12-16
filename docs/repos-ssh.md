# Git over SSH for torca repos

Workers push their result branches to **torca repos**: bare repositories in the repos folder on the Bridge
(`<data dir>/repos`, for example `~/.local/share/torca/repos/app.git`). Networking is pull-only, so the worker
connects out to the Bridge over SSH.

A plain key in `authorized_keys` would give every worker a full shell on the Bridge. Instead each worker key is pinned
to a forced command, `torca repos serve`, which runs only `git-upload-pack` (fetch) or `git-receive-pack` (push) on an
entry of the repos folder and refuses everything else. Which branches a push may change is checked by the repos' own
`pre-receive` hook.

Run the commands below as the user that runs the Bridge, unless they say "on the worker".

## 1. Generate a worker key

On the worker, as the worker's user, create a key used only for torca repos:

```sh
ssh-keygen -t ed25519 -N '' -C 'torca worker' -f ~/.ssh/torca_repos
```

Copy `~/.ssh/torca_repos.pub` (the public half only) to the Bridge. One key per worker lets you revoke a single worker
by deleting its line.

## 2. Authorize it on the Bridge

`torca repos authorize` prints one `authorized_keys` line and writes nothing:

```sh
torca repos authorize --key-file torca_repos.pub
```

```text
command="/home/torca/.local/bin/torca repos serve",restrict ssh-ed25519 AAAA… torca worker
```

- `--allow app,lib` limits the key to those repos (`<repos folder>/app.git` and `lib.git`).
- `--root DIR` serves another repos folder than `<data dir>/repos`.
- `--key "ssh-ed25519 AAAA…"` takes the key on the command line instead of a file.

A key that already carries options (`command=`, `from=`, `no-pty` …) or spans several lines is refused: give the
plain public key. Check the line, then append it yourself:

```sh
torca repos authorize --key-file torca_repos.pub --allow app >> ~/.ssh/authorized_keys
```

The forced command names `torca` by its absolute path (from `PATH`, else the running program), so it keeps working
when `sshd` starts it with a minimal `PATH`. Run `authorize` again after you move the installation.

### Why `restrict` matters

`restrict` turns off everything that a forced command does not cover: port and agent forwarding, X11 forwarding, a
terminal (pty) and `~/.ssh/rc`. Without it, a worker key that cannot get a shell could still open tunnels from the
Bridge into your private network. Keep `restrict` on every torca line, and do not add `permitopen` or `port-forwarding`
to it.

`torca repos serve` itself:

- reads the request from `SSH_ORIGINAL_COMMAND` and accepts only `git-upload-pack '<path>'`,
  `git-receive-pack '<path>'` and the `git upload-pack` / `git receive-pack` spellings, with one path and no options;
- resolves the path (`~/` and relative paths start in the repos folder, which may also be named as their first
  part, as in `repos/app.git`), follows symbolic links, and requires `<repos folder>/<name>.git` to be an existing
  folder with a name of letters, digits, `.`, `_` and `-`;
- runs git directly, without a shell, and drops the `GIT_*` variables a client could send (except
  `GIT_PROTOCOL=version=N`);
- otherwise prints one line, `torca repos serve: refused: …`, and exits 1. An interactive login is refused the same
  way.

## 3. `known_hosts` on the worker

The worker must know the Bridge's host key before its first push, or the push stops at the prompt (or, with
`StrictHostKeyChecking=yes`, fails). On the Bridge, print its key's fingerprint:

```sh
ssh-keygen -lf /etc/ssh/ssh_host_ed25519_key.pub
```

On the worker, fetch the key and compare the fingerprint with the one above before you trust it:

```sh
ssh-keyscan -t ed25519 <private-address> > /tmp/bridge_key
ssh-keygen -lf /tmp/bridge_key
cat /tmp/bridge_key >> ~/.ssh/known_hosts
```

Then add a host alias to the worker's `~/.ssh/config`:

```text
Host torca-bridge
    HostName <private-address>
    User torca
    IdentityFile ~/.ssh/torca_repos
    IdentitiesOnly yes
    StrictHostKeyChecking yes
```

`<private-address>` is the Bridge's address on your private network or VPN, and `User` the account whose
`authorized_keys` holds the line.

## 4. Test it

On the worker, a fetch request prints the repo's refs (press Ctrl-D, or wait for the server to hang up, to end it):

```sh
ssh -i ~/.ssh/torca_repos torca-bridge git-upload-pack "'repos/app.git'"
```

Git itself works the same way:

```sh
git ls-remote torca-bridge:repos/app.git
```

An interactive login and any other command are refused:

```sh
ssh -i ~/.ssh/torca_repos torca-bridge
ssh -i ~/.ssh/torca_repos torca-bridge cat /etc/passwd
```

The first prints `PTY allocation request failed on channel 0` (that is `restrict`) and then
`… refused: no command (interactive logins are not allowed)`; the second prints
`… refused: not a git fetch or push: 'cat /etc/passwd'`. Both exit with status 1.

To try the forced command without SSH, set the variable yourself on the Bridge:

```sh
SSH_ORIGINAL_COMMAND="git-upload-pack 'app.git'" torca repos serve < /dev/null
```
