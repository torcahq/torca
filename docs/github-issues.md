# GitHub issues

## Who may trigger work

On a public repository anyone can open an issue, and anyone with triage access can label it. A label alone therefore
never gets code run. When torca sees the ready label on an issue, it looks up who applied it last and starts the
issue only if that person:

- has **write**, **maintain** or **admin** permission on the repository, or
- is listed in the tracker's `allowed_actors` (GitHub logins, compared without regard to case), for example a bot or
  a contributor with triage access that you trust.

Only the most recent time the ready label was applied counts. If torca cannot tell who applied it (no label event,
or a deleted account), the issue is not started. This holds on every repository, private ones too.

```toml
allowed_actors = ["release-bot", "octo-maintainer"]
```

An issue that is not trusted is not imported. torca leaves one comment on it that says who may trigger work, and
does not comment again for the same labeller. To run it, a maintainer removes the ready label and applies it again;
the next pass then starts it.

If GitHub cannot answer (network error, rate limit, a refused request), torca skips the issue for that pass, leaves no
comment and tries again on the next pass. Permissions are looked up at most once per repository and login per pass,
so a change of permission counts from the next pass on.
