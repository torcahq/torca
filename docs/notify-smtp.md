# E-mail notices (`smtp`)

The `smtp` channel sends each notice as one plain-text e-mail through any SMTP server. It needs no extra package.

```toml
[notify.channels.mail]
type = "smtp"
host = "smtp.example.com"
user = "torca"
password = "env:TORCA_SMTP_PASSWORD"
from_addr = "<sender>@example.com"
to = ["<recipient>@example.com"]
```

| Key | Default | Meaning |
|---|---|---|
| `host` | **required** | the SMTP server |
| `port` | `587` | its port |
| `starttls` | `true` | switch to TLS with `STARTTLS` before the login |
| `ssl` | `false` | TLS from the first byte (usually with `port = 465`) |
| `user` | `""` | login name; set it together with `password`, or neither |
| `password` | `""` | a secret reference: `env:NAME`, `file:PATH` (mode 0600) or `keyring:SERVICE/NAME` |
| `from_addr` | **required** | the sender |
| `to` | **required** | the recipients, at least one |
| `timeout_s` | `10` | how long to wait for each network step |

The password itself is refused in `torca.toml`. It is read when a message is sent, on the machine that sends it, so
that machine needs the variable, file or keyring entry. `keyring:` needs the `torca-cli[keyring]` extra.

## Encryption

`ssl` and `starttls` are exclusive. `ssl = true` turns the `starttls` default off; setting both to `true` is an error.

The server's certificate is always verified against the system's trusted certificates. For a private certificate
authority, set `SSL_CERT_FILE` to its PEM file. A server that offers no `STARTTLS` while `starttls = true` gets
neither the login nor the message.

With `starttls = false` and `ssl = false` everything, the password included, travels unencrypted. Use that only for a
relay on the same machine.

## The message

The subject is `[torca] <title>`. The body is the notice's text, then its links and facts, one `name: value` per line.
Markdown is sent as it is; there is no HTML part.

## Failures

A failed delivery is logged with the type of the error and the SMTP code, never the password, and does not stop a
flow. A message that the server accepts for at least one recipient counts as delivered: the refused recipients are
logged as a count, and the notice is not sent to them again within the cooldown. A message refused for every recipient
counts as failed. If no other channel delivered it either, it is sent again the next time the same notice occurs.

The channel's health check connects, starts TLS, logs in, sends `NOOP` and quits. It sends no e-mail, so it does not
show that the server accepts your sender and recipients. Check that once with your provider.
