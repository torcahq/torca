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

## Importing issues

A `github_issues` tracker makes torca import trusted, labelled issues as torca tickets. torca tickets stays the only
queue: an imported issue is an ordinary ticket, which `torca ticket list` shows and intake runs.

```toml
[trackers.github]
type = "github_issues"
repos = ["example-org/app"]          # owner/name
ready_label = "agent"                # the default
allowed_actors = ["release-bot"]     # optional, see above
token = "file:~/.config/torca/github-issues-token"
# api_url = "https://github.example.com/api/v3"   # GitHub Enterprise only
```

Each repository must belong to exactly one project: the project whose `repo` names that repository (as a slug or a
clone URL). A repository with no such project, or with several, is not read and is reported by every pass.

When a `github_issues` tracker is configured, `torca bridge run` also serves the `github_issues` flow, every
`[intake] poll_interval_s`, one pass at a time. A pass looks at the open issues that carry the ready label and:

- skips the ones it imported before (the ticket's `external_ref` is `gh:<owner>/<name>#<number>`, which the store
  keeps unique, so an issue never becomes two tickets);
- checks who applied the label (see above); an untrusted issue gets its one comment and is not imported;
- skips an issue that changed after the label was applied: an edit of the title or body, a comment, another label.
  Trust is about who applied the label, so torca only imports what that person saw. To import the issue as it is
  now, a trusted person removes the ready label and applies it again. There is no grace period, so the issue's author
  cannot slip an edit in right after the label. A skipped issue is logged as a warning by the `github_issues` flow,
  with the reason;
- adds the ticket, with the issue's title and body as they are at that moment, `created_by = "github:<labeller>"`
  and the issue URL in the ticket's history and [source](../../../docs/writing-tickets.md#where-a-ticket-came-from), posts one comment on the issue that names the ticket and adds the label
  `torca:queued`. If that comment or label fails, the next pass finishes it.

The token needs to read issues and to comment on and label them, and to read collaborator permissions (which takes
write access to the repository).

Requests per pass: 1 list request per page of 100 labelled issues per repository, plus 1 events request per issue
not imported yet, plus at most 1 permission request per new labeller and repository. An untrusted issue adds 1
comments request each pass (and its one comment once); an imported issue adds 1 comment and 1 label request, once.
An imported issue costs nothing on later passes beyond its place in the list.

## Dependencies between issues

A line in an issue's body names an issue that has to be finished first. Case does not matter, the line may be a list
item, and an issue can name at most 20:

```text
Depends on #12
Depends on example-org/lib#7
Depends on: #12, #13
```

The line has to start with `Depends on`; a mention in the middle of a sentence or in a quote does not count. For each
dependency, when torca is about to import the issue:

- if it is a torca ticket already, the new ticket comes after it (`after`, as with `torca ticket add --after`);
- else, if it is open, the issue is not imported yet. torca logs that on every pass and does not comment. An issue
  torca cannot read (no access, deleted, GitHub unavailable) counts as open;
- else (closed, and never a ticket) it is ignored.

An issue that waits is imported by a later pass, once nothing it depends on is open and without a ticket. The rule on
changes still applies: if the waiting issue was edited or commented on after the ready label was applied, apply the
label again.

If trusted issues with the ready label depend on each other in a cycle, none of them is imported, and torca comments
once on each with the cycle. Remove a dependency, then remove the ready label and apply it again on each of them.
An issue in the cycle without the label, or an untrusted one, gets no cycle comment; the others just wait for it.

Each dependency that is not a ticket costs 1 request per pass (once per tracker, however many issues name it), and an
issue in a cycle 1 comments request. This is always on; there is no option to turn it off.

## Progress on the issue

After the import, the same pass mirrors each ticket that changed since the last pass back to its issue. The issue
carries at most one of these labels:

| Ticket state | Label |
|---|---|
| `held`, `ready`, `retry` | `torca:queued` |
| `claimed`, `running` | `torca:running` |
| `in_review` | `torca:in-review` |
| `blocked` | `torca:blocked` |
| `done`, `cancelled` | none |

torca comments once for the ticket's pull request, once when it is blocked (with the note of that change, such as
`run r1: verify_failed`) and once when it is done. Issue comments are public, so they never carry the agent's summary,
flags or ticket comments; `torca ticket show` has those. torca never closes or reopens the issue and never edits its
body.

If GitHub is unavailable, the sync stops and the next pass carries on from there. A deleted issue is logged once and
skipped. An issue GitHub refuses for another reason is logged and tried again on every pass. The first pass after an
upgrade syncs every imported ticket, finished ones too. A changed ticket costs up to 4 label requests, plus 1 comments
request and its new comments when there is something to say.
