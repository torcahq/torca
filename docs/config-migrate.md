# Config file versions

`torca.toml` and `host.toml` may start with a top-level `version`. A file without one is version 1, which is the
current version of both: no breaking change has been made so far, so there is nothing to migrate yet.

```sh
torca config migrate
torca config migrate --write
```

`torca config migrate` converts files written by an older torca and shows the changes as a diff. It changes nothing
until you add `--write`, which first copies each file it changes to `<file>.bak-<n>`, with the first free number `n`.
Comments stay. The global options `--config` and `--host-config` name other files.

`torca config validate` reports a file of an older version and says to run `torca config migrate`. A file with a
version above the one your torca reads is refused by both commands as "written by a newer torca": upgrade torca.

Files in `projects/*.toml` have no version of their own and are not migrated.
