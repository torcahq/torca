# `torca.testing`: where it went

The fakes, harnesses and conformance suites (`torca.testing`) are no longer installed with torca. They are
the package `torca-testing` (import name `torca_testing`, in `plugins/torca-testing/`), a development dependency of
the core and of every plug-in package.

## What to do

- Plug-in authors: add `torca-testing` to the development dependencies of your package and import from
  `torca_testing` (`torca_testing.conformance`, `torca_testing.feeder`). See [writing-plugins.md](writing-plugins.md).
- `torca.testing` stays for this release as a thin module: with `torca-testing` installed it is the same module as
  `torca_testing` (submodules too); without it, importing raises an error that names the package. It goes in the
  next release.
- The `fake` types of runners, publishers and notifiers come with the package. A `type = "fake"` in a file needs
  `torca-testing` installed; otherwise loading it fails with a message that names the package.

## What stays in torca

- The fault hooks `hit(...)` that the Bridge and the job code call: `torca.faults` (`torca_testing.faults`
  re-exports them).
- Nothing in a config file, the store or the web contract changed: no setting, table, record kind or event
  name was tied to the helpers.
