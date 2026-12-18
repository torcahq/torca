# Gateway

The gateway is the Bridge's HTTP endpoint that worker hosts call (SPEC §10.1). Each worker host has
its own token, so one host can be cut off without touching the others.

## Tokens

A token looks like `torca_h_` followed by 43 random characters. The Bridge store (`torca.db`) keeps
only its first 12 characters (the *prefix*, used to find it) and a salted scrypt hash, so a copy of
the store or of a backup does not give access to the gateway.

Create a token on the Bridge and copy it to the worker host:

```sh
torca hosts token add worker-1
```

The token is printed once, on stdout, and is never logged; it cannot be shown again. If it is lost,
add a new one and revoke the old one. A host may hold several tokens at once, which lets you replace
a token without a pause: add the new one, switch the worker to it, then revoke the old one.

List the tokens (host, prefix, created, last used, revoked); the list never shows a token:

```sh
torca hosts token list
```

`last used` is updated at most once a minute per token.

Revoke one token by its prefix, or every token of a host by the host's name:

```sh
torca hosts token revoke torca_h_AbCd
torca hosts token revoke worker-1
```

A revoked token is refused from then on; revoked tokens stay in the list. Every command takes
`--json`. `revoke` exits with code 6 when no valid token matches.

## Proxy

`torca gateway run` serves the gateway: the one inbound service of the Bridge. Prefect keeps
listening on localhost only; worker hosts outside the Bridge's network reach it through the
gateway, at one HTTPS address.

```sh
torca gateway run
torca gateway run --listen 127.0.0.1:4220
```

The gateway listens on plain HTTP. **TLS ends in front of it**, in a reverse proxy or a tunnel
that forwards to the `listen` address; keep `listen` on loopback unless that proxy runs on another
machine. It is configured in `torca.toml`:

```toml
[gateway]
listen = "127.0.0.1:4220"                   # HOST:PORT, plain HTTP
prefect_url = "http://127.0.0.1:4210/api"   # unset means [prefect] api_url
```

What it does:

- `/api/...` requests (every method) and websockets (`/api/events/in`, `/api/events/out`,
  `/api/logs/out` and any other `/api/...` path) need `Authorization: Bearer <token>`, a token
  from `torca hosts token add`. They are forwarded to `prefect_url`, with the body streamed both
  ways, without hop-by-hop headers, and **without the `Authorization` header**.
- A missing, wrong or revoked token gets `401` without a body (a websocket is refused at the
  upgrade with `401`).
- A verified token is trusted for at most 10 seconds without asking the store again, so a revoked
  token stops working within 10 seconds.
- `/healthz` answers `ok` without a token, and says nothing else.
- `POST /torca/v1/github-token` lends a job a GitHub token ([below](#github-tokens-for-jobs)). To know which host
  runs which job, the gateway reads the body of `POST /api/flow_runs/<id>/set_state` and Prefect's answer to it;
  it changes neither.
- Limits: a request body (or a websocket message) may be 10 MB (`413` above); the Prefect server
  must answer within 60 seconds (`504`; `502` when it cannot be reached); a websocket with no
  message either way for 5 minutes is closed (code 1001).
- The token and the `Authorization` header are never logged. Each request is logged on the
  `torca.gateway` logger as `METHOD PATH STATUS host=<host>`, with the host the token belongs to
  (`host=-` when refused); websockets as `WS PATH open|closed host=<host>`.

### What the Prefect client sends

Checked with the pinned Prefect, 3.9.8 (`tests/integration/test_gateway_prefect.py`):

- **HTTP**: the client sends `PREFECT_API_KEY` as `Authorization: Bearer <key>` on every request
  (when `PREFECT_API_AUTH_STRING` is unset; that one wins and is sent as `Basic`). So a worker with
  `PREFECT_API_URL` set to the gateway and `PREFECT_API_KEY` set to its token reads and writes the
  API with no local proxy.
- **Websockets**: to a URL that is not Prefect Cloud, the events and logs clients do **not** send
  `PREFECT_API_KEY`; they send only `PREFECT_API_AUTH_STRING`, in their first message. The gateway
  refuses them with `401`. `PREFECT_CLIENT_CUSTOM_HEADERS` is sent on both HTTP and websockets,
  so a worker also sets
  `PREFECT_CLIENT_CUSTOM_HEADERS='{"Authorization": "Bearer <token>"}'`; with it, the events
  client connects through the gateway. Setting this on workers is part of joining a worker through
  the gateway, not of the gateway itself.

## GitHub tokens for jobs

For a project whose own publisher is a [GitHub App](github-app.md#workers-without-a-github-token) publisher, the
gateway lends a worker a short-lived GitHub token for one repository of one job. Workers call it themselves; it is
not meant for people.

```text
POST /torca/v1/github-token
Authorization: Bearer <host token>
Content-Type: application/json

{"job_key": "torca:<installation>:<tracker>:<id>:r<run>", "repo": "https://github.com/<owner>/<name>.git"}
```

| Status | Body | When |
|---|---|---|
| `200` | `{"token", "expires_at", "repo": "<owner>/<name>", "access": "write" \| "read"}` | lent; `expires_at` is ISO 8601 |
| `400` | `{"error": "bad_request"}` | the body is not that JSON object (at most 4 kB) |
| `401` | none | no, wrong or revoked host token |
| `403` | `{"error": "forbidden"}` | any rule below fails; always the same body |
| `404` | `{"error": "not_found"}` | this gateway does not lend tokens |
| `409` | `{"error": "app_not_installed", "repo", "install_url"}` | the app cannot reach the repository |
| `429` | none, `Retry-After: 10` | more than 60 requests from this host in a minute |
| `502` | `{"error": "github_unavailable"}` | GitHub did not answer |
| `503` | `{"error": "bridge_unavailable"}` | the Prefect server did not answer |

Every answer has `Cache-Control: no-store`. The Bridge lends only if **all** of these hold:

1. **The project.** When the Bridge claims an item and submits its run it records the project with the job key in its
   store (`item.claimed`). That project's own publisher must be `type = "github"`, `auth = "app"`. The run's
   parameters, tags and name are never used: any host can change those through the Prefect API.
2. **The repository** is the project's `repo` (*Contents* and *Pull requests* write) or one of its `context_repos`
   (*Contents* read), on the app's GitHub. Anything else is refused.
3. **The job is unfinished:** the Bridge has not recorded its report (`job.finished`), and its run, found by its
   idempotency key (the job key, which nobody can change after the run is created), is **Running**.
4. **The host runs it.** The gateway sees every Prefect call of a remote worker, with the host its token belongs to.
   When a host's own request moves a run to *Pending* (the Prefect worker taking it) and Prefect accepts it, the
   gateway records that host for the run in the store (`run_claims`) before it passes the answer on. The first host
   recorded keeps the run; a later move by another host, or a forced one, changes nothing. A move to *Running* does
   not count: Prefect accepts it again for a run that already runs. The asking host must be the recorded one.

Each lend is logged on the `torca.gateway` logger as `github-token lent job=… host=… repo=<owner>/<name>
access=write|read`, never the token; each refusal as `github-token refused job=… host=… repo=…: <reason>`, so the
reason is on the Bridge and not in the answer. GitHub is asked at most once per repository and access level while the
Bridge's token has more than 15 minutes left.

What rule 4 does **not** cover:

- **A worker that does not reach Prefect through this gateway** (for example one on the Bridge machine with the
  Prefect API on loopback): the gateway never sees it take a run, so it is refused. Give such a host a token and point
  its `[bridge] api_url` at the gateway, or give it its own `[secrets]` token and a `auth = "token"` project.
- **A host that takes a run it should not have.** Any host token may move a *Scheduled* run to *Pending* through the
  Prefect API, so a host can take a job of a queue it does not serve, or create a run with a job key the Bridge has
  not submitted yet. It then really holds that job, and gets tokens for that job's project repositories: the
  same as a worker that serves that queue. Host tokens are powerful ([security](security.md#host-tokens-and-revocation)).
- **The first seconds of a job:** the Bridge records the project right after Prefect accepts the run. A worker that
  asks in between is refused (`infra_failure`, and the job is retried).
- **Claims are kept 7 days**, longer than any job.

## `torca up` with the gateway

Turn the gateway on in `torca.toml`:

```toml
[prefect]
api_url = "http://127.0.0.1:4210/api"   # loopback only

[gateway]
enabled = true
listen = "127.0.0.1:4220"
```

Then `torca up` starts `torca gateway run` as one more managed child, next to the Prefect server
and the Bridge (log `gateway.log`, pid `gateway.pid` in the state folder), and `torca down` stops
it. With the gateway enabled, Prefect must listen on loopback: `torca up` refuses a `--bind` (or
a `[prefect] api_url`) that is not `127.0.0.1`, `::1` or `localhost`. A worker on the Bridge
machine itself keeps using Prefect directly.

`torca up` prints the next steps for each worker host, and the join line:

```text
torca worker join https://<public url>/api --token <run: torca hosts token add NAME> --no-service
```

1. On the Bridge, `torca hosts token add <host>` prints the host's token.
2. On the worker host, run the join line with the gateway's public address (the TLS address in
   front of it) and that token. See [Joining through the gateway](#joining-through-the-gateway).

The token goes to the Prefect worker that the Watchkeeper starts (as `PREFECT_API_KEY`, and as
the `Authorization` header in `PREFECT_CLIENT_CUSTOM_HEADERS` for Prefect's websockets) and to
torca's own Prefect calls on that host (`worker check`, `worker upgrade`, `worker service
uninstall --purge`). The job flow runs inside that worker, so it has the
token too, but the agent and verify commands of a job never get it: their environment leaves out
every `PREFECT_*` variable. The token is never logged.

`torca worker check` then shows a `gateway` row: `ok` when `/api/health` answers `401` without
the token and `200` with it. It fails (a soft check) when the token is refused, for example after
`torca hosts token revoke`, or when `[bridge] api_url` answers without a token, which means it is
not the gateway.

## Joining through the gateway

```sh
torca worker join https://bridge.example.org/api --token - --no-service --limit 2
```

`--token TOKEN` takes the token on the command line; `--token -` reads it from stdin, which keeps
it out of the shell history and the process list. `join` then:

- reads the Bridge through the gateway with the token, and refuses a version skew as usual;
- writes the token to `host-token` next to `host.toml` (mode `0600`, replaced on `--force`) and
  `host.toml` with

  ```toml
  [bridge]
  api_url = "https://bridge.example.org/api"
  token = "file:/home/me/.config/torca/host-token"
  ```

- runs the usual host checks and the `gateway` check above; the token is never printed.

### torca repos over HTTPS

On a worker with `[bridge] token`, a project that publishes to torca repos clones and pushes
`<gateway>/git/<project>.git` ([git over the gateway](gateway-git.md)) instead of the `ssh://` or
`file://` URL: the JobSpec carries the entry's path on the gateway as `repo.http_path`, and the
gateway is `[bridge] api_url` without its `/api`. The token goes to git as
`http.<gateway>/.extraHeader = Authorization: Bearer …` through the `GIT_CONFIG_COUNT`,
`GIT_CONFIG_KEY_0` and `GIT_CONFIG_VALUE_0` variables of git's own processes: it is never on a
command line, in the clone's `.git/config` or in the agent's or verify commands' environment, and
git sends it only to URLs under the gateway (a context repo on another host gets no header). No
SSH key is needed. These variables need git 2.31 or newer; an older git ignores them and the
gateway refuses the clone with `401`.

A worker without a token, or a JobSpec without `repo.http_path` (from an older Bridge), keeps the
SSH and `file://` rules of [torca repos](repos-ssh.md); a worker on the Bridge machine still uses
the entry on disk when it finds it.

`allowed_repos` is checked against the URL the worker actually uses, so on such a host it lists
the gateway's URL, for example `https://bridge.example.org/git/app.git`.

After `torca hosts token revoke`, the next poll of the worker (within the gateway's 10 second
cache) is refused with `401`; clones and pushes are refused the same way.
