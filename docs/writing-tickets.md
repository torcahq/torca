# Writing tickets as a story file

A story file holds many tickets at once, in YAML or JSON, in the format `torca.tickets/1`. A planning agent or a
person writes it. torca describes and checks the format, and [adds the tickets of a file](#add-the-tickets) once you
have read it.

## Ask a planning agent

The guide is made from your configuration: the required sections, tiers, sizes and projects. Run it where your
`torca.toml` is:

```sh
torca ticket guide
torca ticket guide --json
```

Then ask the agent to read it first, for example:

> Run `torca ticket guide` and read all of it. Then plan the work below as small tickets and write them to
> `stories.yaml` in the format it describes. Use only the tiers, sizes and projects it lists, give every ticket each
> required section, and use `after` where a ticket needs another one first.

If the agent cannot run commands on that machine, paste the guide's output into the request.

## Add the tickets

```sh
torca ticket add --from stories.yaml --dry-run        # check, and show what each ticket would run with
torca ticket add --from stories.yaml                  # add them all, held
torca ticket list --state held
torca ticket approve --batch <batch>                  # lists the held tickets and asks once
```

A file with any problem adds nothing: every problem is printed and the exit code is 2. Otherwise all tickets are added
at once, `held`, and share a batch id, which is printed with the ticket id of each `ref`. Nothing runs before a person
approves them, by batch or by id (see [Held tickets](operations.md#held-tickets)). Adding the same file again adds the
tickets again.

`--approve` adds them `ready` instead. It asks first; give `--yes` when not on a terminal, which includes reading the
file from stdin with `--from -`. For JSON output, put the option before the command: `torca --json ticket add --from
stories.yaml` prints `{"batch": …, "tickets": {ref: id}}`.

## The format

```yaml
schema: torca.tickets/1
tickets:
  - ref: export
    title: Add CSV export
    project: app
    body: |
      ## Why

      People want their data in a spreadsheet.

      ## What to build

      An export button on the report page.

      ## Tests

      A test for the file's columns.
  - ref: export-docs
    title: Document CSV export
    repo: example-org/app
    after: [export]
    body: |
      ## Why

      Nobody finds what is not written down.

      ## What to build

      A section in the user guide.

      ## Tests

      The docs build passes.
```

| Key | Meaning |
|---|---|
| `ref` | **required**: a name for the ticket, unique in the file |
| `title` | **required**: one line of at most 256 characters |
| `body` | **required**: markdown with a `## <name>` heading per required section, at most `[intake] max_body_bytes` |
| `project` or `repo` | **required**, one of the two: a configured project, or its repository |
| `tier`, `size` | a configured tier and size |
| `after` | tickets to wait for: refs in this file (text) or ids of existing tickets (numbers); no cycles |
| `priority` | 0 to 100, higher first |
| `labels` | a list of texts |
| `touches` | files, folders or globs the ticket will change ([rules](landing.md)) |
| `source` | where the ticket came from ([fields](#where-a-ticket-came-from)) |
| `group`, `release` | the named sets the ticket belongs to ([use](#groups-and-releases)) |

Other keys are errors. A file is taken whole or not at all, and every problem is listed with its ticket and key.
Problems of shape (an unknown key, a wrong type) are listed first; the others once the shape is right.

The JSON schema is [`schemas/tickets-1.json`](schemas/tickets-1.json), for editors and agents that check as they write.
It covers the shape only, not what depends on your configuration.

## Where a ticket came from

A ticket made from an item of another tracker can say so. Every field is optional text; torca stores and shows them and
does not interpret them.

| Field | Meaning | Example |
|---|---|---|
| `system` | the kind of tracker | `github` |
| `id` | the tracker's own id, which survives a rename | `10042` |
| `key` | the key people use | `APP-12` |
| `type` | the tracker's own word | `task` |
| `parent` | the key of the item's parent | `APP-3` |
| `url` | a link to the item, `http` or `https`, without a user name or password | `https://tracker.example.org/APP-12` |
| `rev` | the version of the text that the ticket holds | `7` |

```sh
torca ticket add "Add CSV export" --repo app --external-ref example-tracker:10042 \
  --source system=example-tracker,id=10042,key=APP-12,type=task,parent=APP-3
torca ticket list --source example-tracker --source-type task
```

In a story file and in a line of `torca ticket add --json -`, `source` is an object with these keys; quote values that
look like numbers (`rev: "7"`). `external_ref` alone decides whether a ticket exists already: two tickets may have the
same source. Imported [GitHub issues](github-issues.md) have their source filled in.

## Groups and releases

`group` names the set a ticket belongs to, such as a story, and `release` the release it is for. A set appears when a
ticket names it; there is nothing to create, and sets do not nest. It may span projects.

```sh
torca ticket add "Add CSV export" --repo app --group APP-3 --release 2.0
torca ticket list --group APP-3
torca group list
torca group show APP-3
torca release show 2.0
```

`7 of 9 done` counts the tickets torca has, and the tracker they came from may have more. Cancelled tickets are in
neither number and are shown apart; the cost includes them. In YAML, quote a release that looks like a number
(`release: "2.0"`).
