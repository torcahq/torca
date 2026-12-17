# Landing results

## Declaring the files a ticket touches

A ticket can say which files it will change, in `touches`. Tickets that edit the same files often
conflict when the second result lands, so this is where a person or a planning agent tells torca
about it.

```sh
torca ticket add "Add CSV export" --repo app --touches src/app/export.py --touches 'docs/*.md'
```

In a [story file](writing-tickets.md), and in a line of `torca ticket add --json -`, it is a list:

```yaml
touches:
  - src/app/export.py
  - src/app/formats/
```

Each entry is a path relative to the repository root:

| Entry | Means |
|---|---|
| `src/app/export.py` | a file |
| `src/app/formats/` | a folder (ends in `/`) |
| `docs/*.md` | a glob with `*` or `**` |

A leading `./` is removed. An empty entry, an absolute path and a path with `..` are refused. A
ticket has at most 50 entries.

`touches` is a hint used to avoid conflicts, not a limit on what the agent may edit. It is optional,
and torca does not check it against what a run really changes. Nothing is held back because of it
yet. `torca ticket show` prints it.
