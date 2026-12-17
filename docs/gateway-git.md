# Git over the gateway

With the [gateway](gateway.md), remote worker hosts clone torca repos and push result branches over
HTTPS with their host token, so no SSH set-up is needed. The rules are those of
[`torca repos serve`](repos-ssh.md):

- only fetch (`git-upload-pack`) and push (`git-receive-pack`), with git's smart HTTP protocol;
- only an existing entry `<repos folder>/<name>.git`; a name that is not valid, an entry that
  resolves outside the repos folder (a symlink, for example) and every other path get a 404, so no
  file of an entry (`config`, `HEAD`, hooks, objects) can be read directly;
- the entry's `pre-receive` hook limits what a push may update: only new or fast-forward branches
  under the result prefix (`refs/heads/torca/…` by default), never a delete or the base branch.

The repos folder is `[repos] path`, else `<data dir>/repos`, as for `torca repos`.

## URLs

```text
GET  /git/<name>.git/info/refs?service=git-upload-pack
GET  /git/<name>.git/info/refs?service=git-receive-pack
POST /git/<name>.git/git-upload-pack
POST /git/<name>.git/git-receive-pack
```

Each request needs `Authorization: Bearer <token>`; without a valid token the answer is a 401. The
gateway runs `git http-backend` for each request, with `REMOTE_USER` set to the token's host, and
streams the request and response bodies (a gzip request body is passed to git unchanged). The access
log names the host, as for `/api`.

In this first version every valid host token may reach every entry; there is no per-host allow
list as with `--allow` for SSH keys.

## Clients

git sends the token as an extra header. TLS ends in front of the gateway (see
[gateway](gateway.md)); the example uses a local address:

```sh
git -c http.extraHeader="Authorization: Bearer $TORCA_TOKEN" \
  clone http://127.0.0.1:4210/git/app.git
```

To keep the token out of the clone's `.git/config`, pass it with `-c` on every fetch and push rather
than with `git config`.
