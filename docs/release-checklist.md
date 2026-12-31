# Release checklist: `v0.1.0`

Releases are tagged by hand. The version comes from the git tag. Pushing the tag starts the release workflow
(see [Publishing](#publishing)).

## 1. Release candidate

- [ ] CI (`ci-ok`) is green on the release pull request, and on `main` with **Run workflow** for the commit to be tagged.
- [ ] Tag it and push the tag:

  ```sh
  git tag -a v0.1.0-rc -m "v0.1.0-rc"
  git push origin v0.1.0-rc
  ```

- [ ] Install the Bridge and the workers from `v0.1.0-rc`, following [operations.md](operations.md).

## 2. Manual acceptance (item 9)

Use an always-on Bridge and two workers, one of them WSL2. Record the date, the commit and the result of each step.

- [ ] A feeder adds 10 real tasks with `torca ticket add --json -`.
- [ ] They run with the workers' own Claude login.
- [ ] Each result is a pull request into the intended target branch.
- [ ] After the project's merge process merges one, its ticket is `done`, and the source tracker shows it.
- [ ] A job killed on the WSL2 worker runs again.
- [ ] `torca status` shows every job.

A step that fails is fixed on `main`, then tagged as a new candidate (`v0.1.0-rc2`) and repeated.

## 3. Release

- [ ] Item 9 is recorded above or in the release pull request.
- [ ] Decide whether to raise `MIN_WORKER_VERSION` in `src/torca/prefect_io.py`. It is `0.0.0`, so that untagged
      source builds (`0.0.1.devN`) can join. Raising it to `0.1.0` makes the Bridge refuse new joins from those
      builds and from `v0.1.0-rc` (a pre-release sorts before `0.1.0`). If you raise it, merge that change before
      tagging.
- [ ] If this release breaks [version compatibility](upgrade.md#version-compatibility) (for example it raises
      `min_worker_version` above the previous minor release), say so in its release notes, with what to do instead.
- [ ] Update `README.md` if it still says that no tag exists.
- [ ] CI is green on `main` for the commit to be tagged.
- [ ] Tag and push:

  ```sh
  git tag -a v0.1.0 -m "v0.1.0"
  git push origin v0.1.0
  ```

- [ ] Upgrade the Bridge and the workers to `v0.1.0` (see [Upgrade](operations.md#upgrade)).

## Publishing

`.github/workflows/release.yml` runs on every `v*` tag. It publishes `vX.Y.Z` to PyPI and `vX.Y.Z-rcN` to TestPyPI,
without a stored token (trusted publishing), and attaches one wheelhouse per Linux architecture (x86_64, aarch64) and
Python version (3.12, 3.13) to the GitHub release. Any other `v*` tag fails in the first job.

Do these once, before the first tag that should be published:

- [ ] Create the PyPI project `torca-cli` (the command it installs is `torca`; the PyPI project `torca` is somebody
      else's). A "pending publisher" (**Your account → Publishing**) creates it on the first
      upload; it does not reserve the name until then.
- [ ] On PyPI, add a trusted publisher: owner `torcahq`, repository `torca`, workflow `release.yml`, environment
      `pypi`, PyPI project name `torca-cli`.
- [ ] Do the same for the runner packages `torca-runner-codex`, `torca-runner-gemini` and `torca-runner-shell`, the forge
      packages `torca-forge-gitea` and `torca-forge-gitlab`, `torca-tracker-github-issues`, and
      the test kits `torca-testing`: each is a PyPI project
      with its own pending publisher. Until all seven have one, the `publish` job uploads `torca-cli` only; then set the
      repository variable `PYPI_PUBLISH_PLUGINS` to `true`, and change the install commands in the plug-in documents.
- [ ] On TestPyPI (a separate account and project), add the same with environment `testpypi`.
- [ ] In **Settings → Environments**, create `pypi` and `testpypi`. Protect `pypi` with required reviewers, and limit
      both to tags matching `v*` (**Deployment branches and tags**).
- [ ] In **Settings → Rules → Rulesets**, restrict who can create `v*` tags.
- [ ] Last: in **Settings → Secrets and variables → Actions → Variables**, set `PYPI_PUBLISH` to `true`. Without it the
      `publish` job is skipped and a tag makes only the GitHub release with its wheelhouses.

For each release, after pushing the tag:

- [ ] Approve the `publish` job if the environment asks for it.
- [ ] Check that the four `wheelhouse` jobs passed and that the GitHub release has four tarballs.

To install offline, unpack the tarball that matches the machine into an empty folder and run
`uv tool install --offline --find-links <folder> torca-cli` (or `"torca-cli[claude]"`). uv and that Python version must
already be installed.

The `torca-cli` wheel is pure Python, so `--find-links` installs work on macOS too. The published wheelhouses do not: some
dependencies have compiled code, and the tarballs hold their Linux builds. For macOS, run
`python -m pip wheel --wheel-dir <folder> "torca-cli[claude]"` on a connected Mac with the same architecture and Python
version, copy the folder over and install from it with the command above.

# Release checklist: `v1.0.0` (record)

Release 2 is `v1.0.0`. This record is filled in the release pull request, after every Release 2 ticket has landed. It
is written against commit `9e277e4`. The changelog is built there with towncrier; nothing in this section edits
`CHANGELOG.md` or `changes/`.

## 1. Changelog fragments

- [ ] Every merged Release 2 story has a fragment in `changes/`. Missing at `9e277e4`: `M2-E4-S4b`, `M2-E6-S4`
      (GAP: add them, or record in the release pull request why they need none).
- [ ] Release 2 tickets still in progress at `9e277e4` add their fragments before the release PR is merged.
- [ ] `uv run towncrier build --version 1.0.0` in the release pull request, then delete the fragments it used.

## 2. Acceptance on `main`

Release 2 is merged to `main` in the release pull request. The CI runs below are on `main` after that merge. Each
integration and chaos run covers both Prefect versions: the `floor` and `latest` entries of the matrix in
[`ci.yml`](../.github/workflows/ci.yml).

| Item | Check | Test | CI run on `main` | Status |
|---|---|---|---|---|
| 1 | Fair share: 2:1 weights split the work about 40:20 | [`test_fair_share.py`](../tests/integration/test_fair_share.py) | _to fill_ | not run on `main` yet |
| 2 | Budget: 3 jobs a day stop the fourth, resume after midnight | [`test_budget.py`](../tests/integration/test_budget.py) | _to fill_ | not run on `main` yet |
| 3–7 | _not mapped to a test in this repository_ | _to fill from PLAN (g)_ | _to fill_ | _to fill_ |
| 8 | Jobs under the bwrap sandbox | [`test_sandbox.py`](../tests/integration/test_sandbox.py) | _to fill_ | not run on `main` yet |
| 9 | Eviction under disk pressure | [`test_eviction.py`](../tests/integration/test_eviction.py) | _to fill_ | not run on `main` yet |
| 10 | _removed with torca repos and promote ([removed-repos.md](removed-repos.md))_ | | | |
| 11 | _removed with the gateway's git route ([removed-repos.md](removed-repos.md))_ | | | |

The numbers are those the test docstrings give (`M2 acceptance N`). Chaos C11 calls its check "acceptance item 8"
([`test_c11_secret_leak.py`](../tests/chaos/test_c11_secret_leak.py)), which may be a different list. Check the
numbering against PLAN (g) before filling the table.

## 3. Manual checks (maintainer)

- [ ] WSL2 host job: [platforms/wsl2.md](platforms/wsl2.md), run on a real WSL2 host.
- [ ] macOS host job: [platforms/macos.md](platforms/macos.md), run on a real Mac.
- [ ] Live workflow: **Actions → live → Run workflow** on the release tag, as in [live-tests.md](live-tests.md).
- [ ] TestPyPI rc install: tag `v1.0.0-rc`, install `torca` from TestPyPI on a clean machine, and record the result.

## 4. Release

- [ ] Sections 1 to 3 are recorded above or in the release pull request.
- [ ] Decide whether to raise `MIN_WORKER_VERSION` in `src/torca/prefect_io.py` for `1.0.0`. Step 3 of the `v0.1.0`
      checklist above explains the choice. If it is raised, merge that change before tagging.
- [ ] Update the Releases table in `README.md`: Release 2 is `v1.0.0`, released on the date of the tag.
- [ ] CI (`ci-ok`) is green on the release pull request.
- [ ] Tag and push:

  ```sh
  git tag -a v1.0.0 -m "v1.0.0"
  git push origin v1.0.0
  ```

- [ ] Check the four `wheelhouse` jobs and the four tarballs on the GitHub release (see
      [Publishing](#publishing)).
- [ ] Upgrade the Bridge and the workers (see [Upgrade](operations.md#upgrade) and [upgrade.md](upgrade.md)).

## 5. Version notes

`v1.0.0` adds the Release 2 scope listed in the [Releases table](../README.md#releases): other agents, `torca mcp` for
planning agents, the gateway for machines outside your network, budgets and fair share, sandboxing, more forges
and trackers, and PyPI. Upgrading from `v0.1.0`: see [upgrade.md](upgrade.md). Changes are listed in
`CHANGELOG.md` once the release PR builds it.
