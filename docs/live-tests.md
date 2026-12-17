# Live tests

The unit and integration tests use a fake agent and recorded output, which can drift from the real agent CLIs. The
live tests run the real one. Maintainers run them by hand before a release.

`tests/live/test_live_job.py` has two tests:

- **A tiny job:** a local torca stack (a throw-away Prefect server, a Bridge and one worker) on a local bare
  repository with one file. One ticket, "append a line to README", must end `in_review` with a result branch.
- **The deep probe:** one minimal session of the runner, the same one `torca worker check --probe` runs.

No GitHub repository is touched: the "pull request" is a record in a local file.

## Cost

Each run uses your own agent account: a few subscription turns, or a few cents with an API-key login. The job uses a
small model, at most 5 turns and a budget of 0.50 USD; the probe is one turn. A job that fails for an
infrastructure reason is tried once more.

## Run it from GitHub

Open **Actions → live → Run workflow**, choose the branch or tag, and set `runner` (default `claude`, at present the
only one). A maintainer then approves the run in the `live` environment.

The workflow starts only by hand. **It never runs on pull requests**, pushes or a schedule, and it uses no secret:
the agent's login stays on the self-hosted machine.

## Run it on your own machine

On a machine where the agent is logged in (Linux, macOS or WSL2):

```sh
uv sync
uv run pytest -m live tests/live
```

A plain `uv run pytest` never runs these tests.

## Set up (once)

### The `live` environment

In **Settings → Environments**, create `live`, add maintainers as **Required reviewers**, and under **Deployment
branches and tags** allow only `main` and release tags. Create it before the first run: GitHub creates a missing
environment without any protection.

### The self-hosted runner

Use a machine or virtual machine that does nothing else and holds nothing private.

1. Create a user for the runner. As that user, install git, then log in to the agent once (for `claude`: run
   `claude`, then `/login`).
2. Open **Settings → Actions → Runners → New self-hosted runner** and follow the steps as that user. When
   `config.sh` asks for extra labels, enter `torca-live`.
3. Install it as a service (`svc.sh install <user>`, then `svc.sh start`), or start `run.sh` only for the time of a
   release.

> **Warning:** in a public repository, a pull request from a fork can change a workflow so that it asks for the
> `torca-live` label. The `live` environment does not stop that. Under **Settings → Actions → General**, require
> approval for workflows of **all outside collaborators**, read workflow changes before you approve them, and keep
> the runner offline when you do not need it.

The logs of a run are visible to everyone who can see the repository. A failing test prints torca's process logs,
which can contain paths and the machine's details, so give the machine and its user neutral names.

If the login expires, the probe fails: log in again as the runner's user.
