# Phone push with ntfy

The `ntfy` channel sends torca's notices to your phone through an ntfy server. You need no app
account: install the ntfy app and subscribe to your topic on that server. torca does not run the server.

## Configuration

```toml
[notify.channels.phone]
type = "ntfy"
url = "http://127.0.0.1:8090"
topic = "torca-example"
token = "env:NTFY_TOKEN"
```

| Key | Default | Meaning |
|---|---|---|
| `url` | **required** | the server, `http://` or `https://`; no user name, password or query |
| `topic` | **required** | 1 to 64 letters, digits, `-` or `_` |
| `token` | `""` (none) | secret ref (`env:NAME`, `file:PATH` or `keyring:SERVICE/NAME`) of an access token, sent as a bearer token |
| `timeout_s` | `10` | seconds to wait for the server |

The phone has to reach the server too, so a loopback address as above only works for trying it out. On a server
without access control, anyone who knows the topic can read and publish to it: choose a topic that is hard to guess,
or protect it and set `token`. Use `https://` when the token crosses a network you do not trust.

## What a notice looks like

| ntfy | From the notice |
|---|---|
| message | the body (Markdown), cut to 4096 bytes |
| `Title` | the title |
| `Priority` | error `5`, warning `4`, info `3` |
| `Tags` | the notice kind, for example `blocked` |
| `Click` | the first link, if there is one |

A server that cannot be reached, or that answers with anything but success, counts as not delivered.

The health check asks `<url>/v1/health` and checks that the token reference resolves. It publishes nothing, so it
does not show that the token may write to the topic.
