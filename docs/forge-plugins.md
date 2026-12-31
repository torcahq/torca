# Where the forges and the GitHub Issues tracker went

The Gitea, GitLab and GitHub Issues parts are no longer in the `torca` package. Each is a package of this repository that
you install when you want it. The GitHub publisher (`type = "github"`), the `repos` publisher and the `tickets` tracker
stay in torca.

| `type` | Of | Package | Document |
|---|---|---|---|
| `gitea` | `[publishers.<name>]` | `torca-forge-gitea` | [Gitea and Forgejo](../plugins/torca-forge-gitea/docs/forge-gitea.md) |
| `gitlab` | `[publishers.<name>]` | `torca-forge-gitlab` | [GitLab](../plugins/torca-forge-gitlab/docs/forge-gitlab.md) |
| `github_issues` | `[trackers.<name>]` | `torca-tracker-github-issues` | [GitHub Issues](../plugins/torca-tracker-github-issues/docs/github-issues.md) |

The package must be in the environment torca itself runs in. `uv tool install` gives torca an environment of its own, so a
plain `pip install` elsewhere does not reach it; name the package with `--with` instead:

```sh
uv tool install --force --python 3.12 'torca-cli[claude]' --with torca-forge-gitlab
```

A release publishes the packages with the same version as torca, and each needs exactly that torca. Installing from the
repository, upgrading a machine and keeping the packages over `torca worker upgrade` work as for the runner packages: see
[runner-plugins.md](runner-plugins.md).

## What stayed the same

The settings did not change. A `[publishers.<name>]` or `[trackers.<name>]` of one of these types works as before once the
package is installed, on the Bridge and on every worker that reads the file. Without the package, `torca config validate`
and every command that reads the file stop with an error that names it, for example
`tracker type "github_issues" is not installed: add --with torca-tracker-github-issues to the uv tool install of torca-cli, …`.
`promote_via` may still name a `gitea` or `gitlab` publisher.

When a `github_issues` tracker is configured and its package is installed, `torca bridge run` serves the `github_issues`
flow on the intake interval, as before. The package registers that flow itself (entry-point group `torca.tracker_flows`,
see [writing-plugins.md](writing-plugins.md#forge-and-tracker-packages)); the core has no list of it.

No store table changed or was dropped: the feeder's cursor and the outage counters stay in the store, and `torca backup`
keeps them. The web contract keeps its record kinds and event names; the Bridge still sends the feeder's events when the
package is installed.
