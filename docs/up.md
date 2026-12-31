# `torca up`

What `torca up` does and its options are in [operations.md](operations.md#one-command-start).

A fresh installation needs no queue command: `torca up` makes no queue to choose, and the first
`torca ticket add` makes a queue of its own with a drawn name and starts from it (see
[ticket queues](ticket-queues.md#which-queue-a-ticket-is-in)).

## Use PostgreSQL (local, Neon or another provider)

The Prefect server that `torca up` starts uses a SQLite file by default. SQLite has one writer, so with many
concurrent runs (about 25) the server can stop answering. Point it at a PostgreSQL database instead: a local one, a
managed one such as Neon, or any other. Create an empty database first; the server creates its tables on the first
start.

The URL holds a password, so `torca.toml` takes only a reference to it, never the URL itself. There are two forms.

From an environment variable:

```toml
[prefect]
database_url = "env:TORCA_PREFECT_DATABASE_URL"
```

```sh
export TORCA_PREFECT_DATABASE_URL='postgresql://USER:PASSWORD@127.0.0.1:5432/prefect'
torca up
```

From a file, which must be yours with mode `0600` or `0400`:

```toml
[prefect]
database_url = "file:~/.config/torca/database-url"
```

The URL may start with `postgresql+asyncpg://`, `postgresql://` or `postgres://` (what most providers print).
Percent-encode special characters in the user name and password (`@` is `%40`, `/` is `%2F`, `#` is `%23`). Query
parameters are removed; `sslmode` only decides TLS. torca prints the URL only as
`postgresql+asyncpg://user:***@host:port/db`.

`torca up` waits until the database host accepts a TCP connection before it starts the server: up to
`database_wait_s` seconds (default 120). The server then has 5 minutes to become healthy, because the first start
creates the schema.

### TLS

The first of these that applies decides:

1. `database_tls = true` or `false` in `[prefect]`;
2. `sslmode` in the URL: `disable` is off, any other value is on;
3. on, unless the database host is loopback (`localhost`, `127.0.0.1`, `::1`).

With TLS on, the server's certificate and host name are always checked against the system's certificate
authorities, also with `sslmode=require`. A server with a self-signed certificate is therefore refused.

### Move an existing installation

Prefect's run history is not copied to the new database; torca's tickets stay where they are (`torca.db`).

1. Drain the jobs: wait until `torca status` shows no unfinished job.
2. `torca down`.
3. Set `database_url`.
4. `torca up`. It runs `torca bridge apply` after the server's first start; if you run the server another way, run
   `torca bridge apply` yourself.

A server that already runs keeps its database: after a change, run `torca down` and then `torca up`.
