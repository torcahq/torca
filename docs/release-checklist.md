# Release checklist: `v0.1.0`

Releases are tagged by hand. The version comes from the git tag. Pushing the tag starts the release workflow
(see [Publishing](#publishing)).

## 1. Release candidate

- [ ] CI (`ci-ok`) is green on `main` for the commit to be tagged, on two consecutive runs.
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

- [ ] Create the PyPI project `torca`. A "pending publisher" (**Your account → Publishing**) creates it on the first
      upload; it does not reserve the name until then.
- [ ] On PyPI, add a trusted publisher: owner `torcahq`, repository `torca`, workflow `release.yml`, environment
      `pypi`.
- [ ] On TestPyPI (a separate account and project), add the same with environment `testpypi`.
- [ ] In **Settings → Environments**, create `pypi` and `testpypi`. Protect `pypi` with required reviewers, and limit
      both to tags matching `v*` (**Deployment branches and tags**).
- [ ] In **Settings → Rules → Rulesets**, restrict who can create `v*` tags.

For each release, after pushing the tag:

- [ ] Approve the `publish` job if the environment asks for it.
- [ ] Check that the four `wheelhouse` jobs passed and that the GitHub release has four tarballs.

To install offline, unpack the tarball that matches the machine into an empty folder and run
`uv tool install --offline --find-links <folder> torca` (or `"torca[claude]"`). uv and that Python version must
already be installed.

The torca wheel is pure Python, so `--find-links` installs work on macOS too. The published wheelhouses do not: some
dependencies have compiled code, and the tarballs hold their Linux builds. For macOS, run
`python -m pip wheel --wheel-dir <folder> "torca[claude]"` on a connected Mac with the same architecture and Python
version, copy the folder over and install from it with the command above.
