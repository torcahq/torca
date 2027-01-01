# Contributing to torca

Thanks for your interest. torca is **early and used by its author**: Release 1 is being built and tested on real
work, so the most useful contributions right now are bug reports, ideas and questions in
[issues](https://github.com/torcahq/torca/issues).

## How to contribute

1. **Open an issue first** for anything bigger than a typo, so we can agree on the approach before you write code.
2. Fork the repository and create a branch from `main`.
3. Keep pull requests small and focused; describe what changed and why.
4. Pull requests are merged with **squash merge**; `main` is protected and only changes through pull requests.

## License

By contributing, you agree that your contributions are licensed under the [GNU Affero General Public License, version
3](LICENSE), the same license as the project. You also allow the owner of the torca project to offer your contribution
under other license terms, such as a commercial license. You keep the copyright to your work.

## Conduct

This project follows our [Code of Conduct](CODE_OF_CONDUCT.md).

## Security issues

Please report security problems privately, as described in [SECURITY.md](SECURITY.md), not in public issues.

## Development setup

You need [uv](https://docs.astral.sh/uv/) and Python 3.12 or newer.

```sh
uv sync
uv run ruff check
uv run ruff format --check
uv run mypy
uv run pytest
```

- A plain `pytest` runs the unit and conformance tests. Use `-m integration`, `-m chaos` or `-m live` for the others.
  Tests under `tests/integration/` and `tests/chaos/` are marked automatically.
- `mypy` is strict on `src/` and relaxed on `tests/`. New code may not use explicit `Any` (the package `torca-testing`, `plugins/torca-testing/`, may), and
  ruff bans `typing.cast`. The long module list in the `[[tool.mypy.overrides]]` blocks of `pyproject.toml` names the
  old modules that still fail; do not add to it.
- Keep types tight: parse outside data (files, JSON, API answers) into a Pydantic model where it enters, and decide by
  type, never by the wording of a message. Internal values may be frozen dataclasses.
- The version comes from git tags, so build from a full clone.
- Optional: `uvx pre-commit install` runs ruff and gitleaks before each commit.

## GitHub API emulator

Tests of code that talks to GitHub can use the stateful emulator in `tests/support/github_api.py` instead of mocking
single endpoints. Import the `github_api` fixture, seed it (`add_repo`, `add_user`, `grant`, `add_issue`, …) and run
the code under test: state carries over between requests, `requests` lists what was sent and `fail_next` injects 5xx
and 429 answers. The module docstring lists the endpoints and where they are simpler than GitHub.

```python
from tests.support.github_api import GithubEmulator, github_api

__all__ = ["github_api"]  # keeps the imported fixture from looking unused
```

## Continuous integration

`.github/workflows/ci.yml` runs in steps, so that a feature merges quickly and `main` still gets every test:

| When | What runs |
|---|---|
| Pull request to `release/*` | the quick set: `lint`, `types`, `secrets`, `changelog`, `plugin-example` (the example package and the runner packages of `plugins/`), and `unit` and `integration` on Python 3.12 |
| Push to `release/*` (after a merge) | what the quick set left out: `unit` on 3.13 and 3.14, `unit-macos`, `load`, `chaos` |
| Pull request to `main` | everything |
| Nightly, and **Run workflow** | everything, also `integration` on Python 3.13 and on the lowest supported Prefect |

Nothing runs on `main` itself: it takes only pull requests that are up to date, so the same files were just tested.

A red run on a release branch comes first: fix it before the next feature is merged. The jobs:

| Job | Checks |
|---|---|
| `lint` | `ruff check` and `ruff format --check` |
| `types` | `mypy` |
| `unit` | unit and conformance tests on Python 3.12, 3.13 and 3.14, without tests marked `quarantine` |
| `unit-macos` | unit tests on macOS with Python 3.12, without tests marked `quarantine`; a test stuck for 2 minutes fails |
| `integration` | end-to-end tests against real Prefect servers, Python 3.12 (nightly also 3.13), in 4 shards |
| `load` | integration tests that keep a machine busy for minutes, and the newest release's worker against this Bridge (`OWN_JOB` in `scripts/ci_shard.py`) |
| `chaos` | fault-injection tests (killed workers, full disks, outages), in 3 shards |
| `secrets` | gitleaks over the commits of the pull request (the whole history nightly) and over the tree |
| `changelog` | the pull request adds a fragment in `changes/` (pull requests only) |
| `ci-ok` | fails if any job above failed or was cancelled; only a `unit-macos` that GitHub never started (no macOS runner free) passes, with a warning |

A pull request that needs no changelog entry (CI or typo fixes, for example) gets the label `no-changelog`, which
only people with triage access can set. Set it when you open the pull request. If you add it later, press
**Re-run failed jobs**: a label does not start a new run.

`integration` and `chaos` run in shards (below). They use the Prefect version that `uv.lock` resolves. The lowest Prefect that
`pyproject.toml` allows (`floor`) is tested nightly and with **Run workflow** (`workflow_dispatch`).

### Slow machines

The integration and chaos tests wait for real processes, so their wait limits are tuned for a workstation.
`TORCA_TEST_TIME_SCALE` stretches all of them at once: `wait_until`, the tests' own deadlines and each test's
`@pytest.mark.timeout`. CI sets it to `2`. Set it on a slow or busy machine too
(`TORCA_TEST_TIME_SCALE=2 uv run pytest -m integration`); a new wait in a test should use `wait_until` or
`torca_testing.prefect_harness.scaled(seconds)` (from the package `torca-testing`, a development dependency of the core and of every plug-in) so that it follows the setting.

### CI shards

`scripts/ci_shard.py` spreads the test modules of `tests/integration` and `tests/chaos` over 4 and 3 jobs, balanced
by the times in `tests/ci_durations.json`. A new module needs an entry there (a unit test checks it).
Refresh the file when one shard takes much longer than the others:

```sh
uv run pytest -n 4 -m "integration and not chaos and not quarantine" tests/integration -q --durations=0 > integ.txt
uv run pytest -n 2 --dist loadfile -m "chaos and not quarantine" tests/chaos -q --durations=0 > chaos.txt
```

Sum the `setup`, `call` and `teardown` seconds per module and write them to `tests/ci_durations.json`.

A new job must be added to the `needs` list of `ci-ok`. Actions are pinned to a full commit SHA, with the version in
a comment.

### Branch protection (maintainers)

Do this once, after the workflow is on `main`:

1. Create the label `no-changelog` (**Issues → Labels → New label**).
2. Open **Settings → Rules → Rulesets** and edit the ruleset that targets the default branch (or create one).
3. Enable **Require a pull request before merging**.
4. Enable **Require status checks to pass** and, under it, **Require branches to be up to date before merging**.
5. Add the check `ci-ok` with GitHub Actions as its source and make it the only required check. The search only
   offers checks that ran recently.
6. Leave **Require merge queue** off and the bypass list empty, and save.

There is no merge queue: a pull request whose `ci-ok` is green on the current `main` merges at once (squash). If
`main` moved in the meantime, press **Update branch**; CI runs again on top of the new `main`.

Do not require the other jobs one by one: `ci-ok` covers them, so the rule never changes when jobs are added.

## Stories

Planned work is split into stories with IDs such as `M1-E2-S1`, one pull request per story. A story names its scope
and numbered acceptance criteria. Anything outside the scope is not part of it; if a story cannot be finished without
breaking its scope, say so in the pull request instead of widening it.

## Definition of done

A pull request is mergeable only when all of these hold:

1. **Acceptance criteria:** every numbered criterion has a passing test (with the test name the story gives, if it
   gives one) or the evidence it asks for in the PR description. None is dropped silently; changing a wrong one needs
   the reviewer's agreement, noted in the PR.
2. **Tests:** `uv run pytest` passes. Changes to flows, Prefect calls, the supervisor or the CLI also pass
   `uv run pytest -m integration`, and chaos work passes `-m chaos`. New code in `src/` has unit tests; aim for at
   least 85 % coverage of changed lines (`uv run pytest --cov=torca`; reported, not enforced).
3. **Types and lint:** `ruff check`, `ruff format --check` and `mypy` are clean. A new `type: ignore` needs an error
   code and a reason; a `noqa` needs a rule code.
4. **Scope:** only the files in scope (plus tests, fixtures and the story's own docs) change. Deviations from the
   specification are listed in the PR.
5. **Docs:** user-visible behaviour (CLI, config keys, outcomes, notifications) is documented, or described in the PR
   for a later docs story. Public functions and Protocol methods have docstrings.
6. **Changelog:** one fragment `changes/<story-id>.<added|changed|fixed|security>.md`, one line, written for users.
7. **No secrets or personal data** (see below).
8. **Dependencies:** no new runtime or development dependency unless the story allows it; `uv.lock` changes only then.
9. **CI:** required checks pass, the branch is up to date with `main`, and the squash commit is titled
   `<story-id>: <title>`.

## Parallel work

Several stories are often in progress at once. To avoid merge conflicts:

1. **Stub first, fill later.** One early story creates each shared registry complete (entry points in
   `pyproject.toml`, CLI command groups, flow entrypoints). Later stories edit only the module they own.
2. `model.py` has a single owner story. New types go in the module that uses them; two stories that both add fields to
   `model.py` must not run in parallel.
3. `prefect_io.py` gains functions only when a story's scope names them.
4. No re-exports from package `__init__.py` files; the only exception is `torca.__version__`.
5. The root `tests/conftest.py` is shared; put story fixtures in a `conftest.py` in a sub-directory.

## Public repository hygiene

- No real host names, IP addresses, e-mail addresses, user names or organisations. Use `example.org`,
  `example.internal`, `example-org/api`, `host-a` and `host-b`, and the users `octo-maintainer` and `drive-by-user`.
- Tests that need an address use loopback only; mock the resolver for "public address" checks.
- Fake secrets contain the literal `FAKE` (for example `ghp_FAKE0000000000000000000000000000000000`). Build them at
  runtime where a scanner might still match them. Tests in CI never need real credentials.
- `gitleaks detect` must pass. `.gitleaks.toml` allows only tokens that contain `FAKE`.
