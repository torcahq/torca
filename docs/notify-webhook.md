# Webhook notifications

The `webhook` channel sends each notice as an HTTP `POST` with a JSON body, to anything that accepts HTTP. It
carries notices only, not the full event stream.

```toml
[notify.channels.hook]
type = "webhook"
url = "http://127.0.0.1:4210/notify"
token = "env:TORCA_WEBHOOK_TOKEN"
headers = { "X-Source" = "torca" }
```

| Key | Default | Meaning |
|---|---|---|
| `url` | **required** | an `http://` or `https://` address |
| `token` | `""` | secret ref (`env:`, `file:` or `keyring:`), sent as `Authorization: Bearer <token>` |
| `timeout_s` | `10` | seconds allowed for each network step (connect, write, read) |
| `headers` | `{}` | extra request headers, plain values only |

Secrets go in `token`, never in `headers`: header values are stored as written in the config file. An
`Authorization` header cannot be combined with `token`. Use `https://` when the token leaves the machine.

## Payload

```json
{
  "schema": "torca.notification/1",
  "kind": "blocked",
  "severity": "warning",
  "title": "Ticket blocked",
  "body_md": "The task failed.",
  "links": {},
  "dedup_key": "blocked:example",
  "facts": {}
}
```

`kind` names the notice, `severity` is `info`, `warning` or `error`, and `body_md` is Markdown. Secrets known to
torca are redacted from `title`, `body_md` and the values of `links` and `facts` before sending. Requests are not
signed.

## Delivery

A 2xx answer counts as delivered. Any other answer (redirects are not followed), a timeout, a connection error or a
token that cannot be resolved counts as a failure: torca logs it and carries on. The notice is not queued; if no
channel delivered it, it is offered again the next time it occurs.

A health check of this channel sends nothing, because any request could create a notice at the other end. It
reports ok with the detail `not checked`, so it does not show that the endpoint is reachable.
