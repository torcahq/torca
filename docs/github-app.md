# GitHub App

With a GitHub App the Bridge talks to GitHub without any personal token: no token per machine, nothing that expires
and has to be renewed by hand. The Bridge holds the app's private key and asks GitHub for a short-lived token each
time it needs one. Workers need nothing: on torca repos projects only the Bridge talks to GitHub (see
[promote.md](promote.md)).

## Set-up in 3 steps

1. **Create the app.** On the Bridge:

   ```sh
   torca connect github --app
   ```

   It prints a local address such as `http://127.0.0.1:4210/` (and opens it in a browser when it can). The page
   sends you to GitHub, which shows the app with its permissions; one click on **Create GitHub App** creates it.
   GitHub then sends the browser back to the local address and torca receives the app's id and private key.
   Add `--org example-org` to create the app in an organization instead of your account, and `--app-name NAME` to
   choose its name (default `torca-<name>`).

2. **Install it.** The command ends with the install link. Open it, choose the organization or account and pick the
   repositories: all, or only some.

3. **Use it.** The command added the publisher to `torca.toml`; point projects at it with `promote_via`:

   ```toml
   [publishers.gh]
   type = "github"
   auth = "app"
   app_id = 123456
   private_key = "file:/home/<user>/.config/torca/secrets/github-app-gh.pem"

   [projects.web]
   repo = "https://github.com/example-org/web.git"
   publisher = "store"   # a "repos" publisher
   promote_via = "gh"
   ```

   Then run `torca doctor`: it checks that the app can get a token for every repository it serves.

### On a machine without a browser

The answer from GitHub goes to `127.0.0.1` on the machine whose browser you use. On a headless Bridge, forward the
port first (`ssh -L 4210:127.0.0.1:4210 <bridge>` and `--port 4210`). If the answer still does not arrive, the
browser shows an address with `?code=...`: run the command again with `--code <that code>`. A code works once, for
one hour.

| Option | Meaning |
|---|---|
| `--app` | create a GitHub App instead of storing a token |
| `--name NAME` | name of the `[publishers.<name>]` table (default `gh`) |
| `--app-name NAME` | the app's name on GitHub (default `torca-<name>`) |
| `--org ORG` | create the app in this organization |
| `--code CODE` | the code GitHub gave; no local server |
| `--port PORT` | local port for GitHub's answer (default: any free port) |
| `--no-browser` | print the address, do not open it |
| `--api-url URL` | API address of a GitHub Enterprise server |
| `--force` | replace the stored key; an existing table is left as it is |
| `--json` | print `name`, `app_id`, `slug`, `secret_path`, `install_url` and `warnings` |

## Permissions and why

The app is private and asks for exactly these repository permissions, no more:

| Permission | Access | Why |
|---|---|---|
| Contents | read and write | push the result branches |
| Pull requests | read and write | open pull requests and read their state |
| Issues | read and write | the [GitHub Issues feeder](github-issues.md): read, label, comment and close issues |
| Metadata | read | required by GitHub for every app |

There is **no Workflows permission**: a GitHub App without it cannot push changes to `.github/workflows/`, so an
agent cannot change CI without a person reviewing it. The app has no webhook and subscribes to no events.

## How tokens are made

For each repository the Bridge signs a JWT with the app's key (valid for under 10 minutes), looks up the app's
installation on the repository's owner (remembered) and asks for a token limited to that one repository. The token is
reused until 5 minutes before it expires (GitHub gives one hour). Tokens stay in the Bridge's memory, are never written
to disk and are hidden in logs and output like every other secret.

The private key is a `0600` file in the Bridge's secrets folder. [`torca backup`](operations.md) includes it, so
keep backups private. If the key leaks, generate a new one in the app's settings on GitHub, put it in the same file
and delete the old one there.

## Adding a repository

Tick it in the app's installation: GitHub, **Settings → Applications → Installed GitHub Apps** (or the organization's
settings) → the app → **Configure** → **Repository access**. Nothing changes in torca. If a project's repository is
missing, publishing and `torca doctor` say so and give the install link.

## The Issues feeder

A `github_issues` tracker can use the same app:

```toml
[trackers.issues]
type = "github_issues"
repos = ["example-org/web"]
auth = "app"
app_id = 123456
private_key = "file:/home/<user>/.config/torca/secrets/github-app-gh.pem"
```

## Tokens still work

`auth = "token"` (the default) keeps the token form of [connect-github.md](connect-github.md). A publisher with
`auth = "app"` is used on the Bridge only, as `promote_via`; a project whose own `publisher` has `auth = "app"` is
refused, because workers have no key.
