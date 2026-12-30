# torca repos, promote and the git gateway: where they went

torca repos (a code store on the Bridge), `torca promote` (publishing its branches to a forge) and the gateway's
git route (`/git/<project>.git`) were built for workers that hold no forge token. They are no longer part of
torca. The supported set-up is a worker that pushes its result branch to the forge itself and opens the pull
request; the Bridge reads the pull request and, with the merge gate, merges it.

## What to do

- Give each project a `github` publisher (token or GitHub App, [connect GitHub](connect-github.md),
  [GitHub App](github-app.md)) as its `publisher`. A publisher with `type = "repos"` is a configuration
  **error**: its jobs could not run.
- Put the project's repository (not a torca repos URL) in the worker's `allowed_repos`.
- Drop `[repos]` from `torca.toml` and `host.toml`, and `promote` from each project. Torca ignores them and
  says so in `torca config validate` and at start-up ("no longer part of torca, ignored") for this release; a
  Bridge and its workers can be upgraded one after the other on their present files.
- `torca repos`, `torca promote` and `torca gateway`'s git route are gone. The old clone paths
  (`local_path`, `http_path`) of a job spec stay in the contract as optional fields that are no longer filled.

## What stays

- The GitHub publisher with a token or a GitHub App, on the Bridge and on workers.
- With `auth = "app"`, workers that hold no key still borrow a short-lived token from the Bridge. That path
  works only through the gateway, so `torca gateway run` and `[gateway]` stay for it
  ([gateway](gateway.md)); its git route is gone.
- Old rows. No store migration drops a table; `torca backup` keeps what the store has, including the
  `torca repos` bundles of an existing code store (also from the folder an old `[repos] path` named). Old `item.promoted` and `repos.prune` events stay in the
  store and in the web contract as optional record kinds and event names; the Bridge no longer sends new ones.

- `gate.mode = "batch"`. The batch train runs only for a project with a torca repos entry, so it lands nothing
  for a new project. The setting still loads, with a warning; use `serial`.

## Moving a project that used torca repos

1. Connect a `github` publisher and set it as the project's `publisher`.
2. Push any result branch still waiting in the store to the forge by hand, from the Bridge's data folder
   (`<data dir>/repos/<project>.git`, or `<path>/<project>.git` if `[repos]` had a `path`), and open its pull request.
3. Remove `[repos]`, `promote` and the `repos` publisher from the files, then run `torca config validate`.
