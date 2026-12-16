# Release checklist: `v0.1.0`

Releases are tagged by hand. The version comes from the git tag. There is no release workflow and nothing is
published to PyPI yet.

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
