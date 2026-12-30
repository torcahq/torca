# GitLab

The `gitlab` publisher is a **pull-request-reading forge only**: it is named in a project's `promote_via` and runs on the
Bridge only, where the [landing watch](../../../docs/landing.md) reads merge requests through it. It cannot publish from a
worker, so it is not usable as a project's own `publisher`. (torca repos, which used to push for it, is gone: see
[removed-repos.md](../../../docs/removed-repos.md).)

```toml
[publishers.gitlab]
type = "gitlab"
token = "file:~/.config/torca/gitlab-token"
# api_url = "https://gitlab.example.org/api/v4"   # self-hosted; the default is https://gitlab.com/api/v4

[projects.web]
repo = "https://gitlab.com/example-org/app.git"
promote_via = "gitlab"
```

`repo` is an HTTPS URL; subgroups work. For a self-hosted server set `api_url` too, or torca asks gitlab.com.

## Token

Use a **project access token** with the `api` scope and the Developer role (Maintainer if only Maintainers may merge
into the base branch). `api` also covers pushing over HTTPS. git gets the token as the password through an askpass
helper; GitLab accepts any non-empty user name with it. `read_token`, when set, needs `read_api` and is used to read
merge requests and pipelines.

The `healthcheck` of the publisher reads `GET /user` and the token's scopes (`/personal_access_tokens/self`). It fails
without the `api` scope and, for a repository, below the Developer role, and warns when the token has Owner rights.

## Merge requests

- A result that did not pass verify opens as a draft (title prefix `Draft:`); `pr_labels` become labels.
- Merge requests from forks with the same branch name are ignored.

## Pipeline status

The checks of a branch are the head pipeline of its merge request:

| Pipeline | Checks |
|---|---|
| `success` | `green` |
| `failed`, `canceled` | `red`, naming the failed jobs (jobs with `allow_failure` left out) |
| `skipped`, or no pipeline | `none` |
| anything else (`created`, `pending`, `running`, `manual`, …) | `pending` |

A head pipeline of an older commit reads `pending`. Right after a push GitLab may not have created the pipeline yet,
which reads `none`.

## Merge

`merge` and `squash` are supported; the project's own merge method and squash settings still apply. `rebase` is not a
choice of GitLab's merge call and answers `not_mergeable`. A refused merge gives `conflict`, `checks` (required
pipeline or status checks not passed), `denied` (the token may not merge) or `not_mergeable` (closed, draft, not
approved, branch moved, or GitLab still working out whether it can merge: try again).
