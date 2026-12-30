# Event sinks

An event sink forwards torca's lifecycle events to a webhook, so that other tools can follow torca without reading
its store. The Bridge sends the events from its reconcile pass. A slow or broken receiver does not hold up intake,
reports or the repairs of the pass, and events wait in the store while it is down.

## Configure

In `torca.toml` on the Bridge:

```toml
[[events.sinks]]
name = "ops"
type = "webhook"
url = "http://127.0.0.1:8080/torca"
token = "env:TORCA_OPS_TOKEN"
kinds = ["job.*", "item.*"]
batch_max = 100
```

| Key | Default | Meaning |
|---|---|---|
| `name` | **required** | unique; letters, digits, `_` and `-`. It names the sink's cursor, so a renamed sink is a new one |
| `type` | **required** | `"webhook"` |
| `url` | **required** | `http` or `https`, without a user name or password |
| `token` | `""` | secret ref, sent as `Authorization: Bearer <token>`; `""` sends no header |
| `kinds` | `["*"]` | globs over the event type |
| `batch_max` | `100` | most events in one request |
| `from_start` | `false` | `true` sends a new sink every stored event, oldest first |

A new sink starts at the current end: it gets the events recorded after the first pass that sees it.

## What is sent

One `POST` with a JSON body:

```json
{
  "schema": "torca.events/1",
  "installation": "1a2b3c4d",
  "events": [
    {
      "id": 42,
      "ts": "2026-01-15T09:30:00+00:00",
      "type": "job.finished",
      "job_key": "…",
      "ticket_id": 7,
      "dedup_key": "…",
      "data": {}
    }
  ]
}
```

`job_key`, `ticket_id` and `dedup_key` can be `null`. Secrets are redacted before an event is stored.

Event types begin with `job.`, `item.`, `reconcile.`, `watch.` or, with the `github_issues` tracker package, the feeder's own
bookkeeping. Set `kinds` to leave out what you do not need.

## Delivery

- Any 2xx answer accepts the batch. Anything else, including a redirect, or no answer within 10 s keeps it.
- Delivery is at least once: a batch can arrive again. Use `installation` and `id` to drop repeats.
- Each pass sends one batch per sink, so a backlog drains at `batch_max` events per `[reconcile] interval_s`.
- After a failure the sink is skipped for 2, 4, 8, … passes, at most 30 minutes' worth. The failure is logged and
  listed in the pass's `skipped`.

## Files

Each sink has `<data dir>/sinks/<name>.cursor`, the id of the last event it is done with, and, while it is failing,
`<name>.backoff`. Delete the `.backoff` file to retry on the next pass. Deleting the `.cursor` file makes the sink
new again.
