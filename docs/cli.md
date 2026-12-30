# CLI reference

`torca COMMAND …`. Every command and group lists its commands and options with `-h` or `--help`.

```sh
torca -h
torca ticket add -h
torca --verbose worker run
```

## Options of `torca`

They go before the command name.

| Option | Meaning |
|---|---|
| `-h`, `--help` | help; works on every command and group |
| `-v`, `-V`, `--version` | print the version and exit; `torca version` prints the same line. `-v` before a command is refused: it meant "log more" up to 1.7 |
| `--verbose` | log more; `--verbose --verbose` adds debugging output. It has no short form |
| `-q`, `--quiet` | log errors only |
| `--json` | print machine-readable JSON |
| `--config PATH` | `torca.toml` to use instead of the default one |
| `--host-config PATH` | `host.toml` to use instead of the default one |
| `--on HOST` | run the command on the Bridge over SSH ([remote CLI](remote-cli.md)) |

## Notices about the settings files

Old names (`[projects.<name>]`) and settings of removed parts are not errors. They are told in full by
`torca config validate`, `torca config migrate` and `torca doctor`, and logged once when a long-running service
starts (`torca bridge run`, `torca worker run`, `torca cloud run`, `torca gateway run`). Every other command says
nothing about them. An error in the settings is shown by every command.
