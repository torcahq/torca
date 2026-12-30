# Gitea and Forgejo

The `gitea` publisher is a [forge](../../../docs/forges.md) for Gitea and Forgejo. It is a **merge-gate forge only**: it is named in
a project's `promote_via`, and the Bridge reads and merges pull requests through it ([merge gate](../../../docs/gate.md), batch
train). It cannot publish from a worker, so a project cannot use it as its own `publisher`. (torca repos, which used
to push for it, is gone: see [removed-repos.md](../../../docs/removed-repos.md).)

## Configuration

```toml
[publishers.forge]
type = "gitea"
api_url = "http://127.0.0.1:3000/api/v1"   # required
token = "env:GITEA_TOKEN"                   # a reference, never the token itself

[projects.web]
repo = "http://127.0.0.1:3000/example-org/app.git"
promote_via = "forge"
```

`read_token` is optional and falls back to `token`; torca uses it to read pull requests and commit statuses. Use
`https` unless the server is on the same machine: the token is sent with every request.

Create the token for a user that has write access to the repository and no admin rights, with the scopes
`read:user`, `write:repository` and `write:issue` (labels). Gitea and Forgejo accept a token as the git password with
any user name; torca uses `x-access-token`.

## How it maps

- **Draft:** there is no draft flag, so a draft pull request gets the title prefix `WIP: `, which blocks its merge.
  A server with other `WORK_IN_PROGRESS_PREFIXES` does not treat it as a draft.
- **Labels:** a label in `pr_labels` that the repository lacks is created.
- **Checks:** the combined commit status. `success` (and `skipped`) is green; `failure`, `error` and `warning` are
  red; `pending` and unknown states are pending; a commit without statuses is `none`.
- **Merge:** `merge`, `squash` or `rebase`, as far as the repository allows the method. Gitea answers most refusals
  with the same status (405), so torca reads the message and the pull request to name the reason. A merge asked for
  while the server still computes whether the branches merge can be reported as `conflict`; ask again.

## Limits

- `torca connect` and the pull request check of `torca doctor` know GitHub only; set the table up by hand.
- Gitea Actions are seen only through the commit statuses they post.
- torca is tested against an emulator of the API (`torca_forge_gitea.testing`). Check your server once: let the merge
  gate merge a pull request and see that it lands.
