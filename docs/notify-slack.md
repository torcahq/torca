# Slack notices

The `slack` channel posts torca's notices to a Slack channel through a
Slack incoming webhook. It needs no app token and only outgoing HTTPS.

## Set it up

1. In Slack, create an incoming webhook for the channel that should get the notices and copy its URL.
2. The URL is the secret: anyone who has it can post to the channel. Keep it out of `torca.toml`. Put it in a file
   that only the service user can read:

   ```sh
   install -m 600 /dev/null ~/.config/torca/slack-webhook
   # paste the URL into that file with an editor
   ```

3. Add the channel:

   ```toml
   [notify.channels.team]
   type = "slack"
   webhook_url = "file:~/.config/torca/slack-webhook"
   ```

| key | default | meaning |
|---|---|---|
| `webhook_url` | **required** | secret reference to the URL: `env:NAME`, `file:PATH` or `keyring:SERVICE/NAME` |
| `timeout_s` | `10` | timeout of one request in seconds, at most 10 |

## What arrives

The title, the severity (Info, Warning or Error, each with an emoji), the body and a line of links. The body is shown
as Slack `mrkdwn`, which differs from Markdown: for example `**bold**` and `[label](url)` appear as written. Long
texts are cut at Slack's limit of 3000 characters. Mentions such as `<!channel>` in a notice are shown as text.

## Failures

A notice counts as not delivered on a network error or an answer other than 2xx. If Slack answers 429 or 503 with
`Retry-After`, torca waits and tries once more, provided that this fits into 10 seconds in total.

The health check only looks at the URL (`https`, a host and a path). Slack has no dry-run endpoint, so a revoked or
mistyped webhook shows up only when a notice is sent.
