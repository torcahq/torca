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

`torca up` prints the next steps for each worker host:

1. On the Bridge, `torca hosts token add <host>` prints the host's token.
2. On the worker host, put the token in a file only that user can read, and name the gateway and
   the file in `host.toml`:

   ```toml
   [bridge]
   api_url = "https://bridge.example.org/api"   # the TLS address in front of the gateway
   token = "file:~/.config/torca/host-token"
   ```

3. Run the `torca worker join` line that `torca up` printed, with the gateway's address.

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
