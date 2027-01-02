# Writing tickets as a story file

> New to queues and groups? [A queue is one piece of work](feature-queues.md) explains them with one example.

A story file holds many tickets at once, in YAML or JSON, in the format `torca.tickets/1`. A planning agent or a
person writes it. torca describes and checks the format, and [adds the tickets of a file](#add-the-tickets) once you
have read it.

## Ask a planning agent

Sections are advice unless you require them: a ticket with free text and no headings is accepted. A team that wants every ticket to say why it exists, what to build and how to test it sets `[tickets] required_sections = ["Why", "What to build", "Tests"]`, and a story file (`ticket add --from`, the MCP tools) and `ticket edit` then refuse a text without those `## ` headings. A single `ticket add` does not check them.

A repository can ask for other headings than the rest: `required_sections` in its profile (`torca repo set NAME --set 'required_sections=["Why", "Tests"]'`) is used in place of `[tickets] required_sections` for its tickets, `[]` means none, and unset means the Bridge's list. A repository that a ticket names by its address and that is new uses the Bridge's list. `torca ticket guide` shows the Bridge's list and, below it, each repository that differs.

The guide is made from your configuration: the required sections (none unless `[tickets] required_sections` names some) and repository profiles (`torca ticket add --repo <name or address>`; `--project` is an alias; no entry in the settings is needed). Run it where your
`torca.toml` is:

```sh
torca ticket guide
torca ticket guide --json
```

Then ask the agent to read it first, for example:

> Run `torca ticket guide` and read all of it. Then plan the work below as small tickets and write them to
> `stories.yaml` in the format it describes. Use only the projects it lists, give every ticket each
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
tickets again, except those that have an `external_ref` already in the store: they are left as they are
([details](#adding-a-file-again-and-fix-tickets)).

`--approve` adds them `ready` instead. It asks first; give `--yes` when not on a terminal, which includes reading the
file from stdin with `--from -`. For JSON output, put the option before the command: `torca --json ticket add --from
stories.yaml` prints `{"batch": …, "tickets": {ref: id}}`.

## Ask what became of a ticket

```sh
torca ticket show 12 --short            # or --short --json
```

`--short` prints only what a caller asks: why the ticket waits, its run, what was pushed, what failed and what can be
done now. The planning agent gets the same answer from `ticket_show` ([docs/mcp.md](mcp.md#ticket_show)). What was
pushed comes from the run's own report (the commit, branch and pull request torca recorded), never from the agent's
text. `torca ticket show 12` without `--short` is unchanged.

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
| `project` or `repo` | one of the two: a known repository by name, or an address (`https://example.org/owner/name`, `owner/name`) that is registered with the tickets; left out, the `origin` of the checkout `torca ticket add --from` is run in |
| `after` | tickets to wait for: refs in this file (text) or ids of existing tickets (numbers); no cycles |
| `after_pass` | review tickets that must say PASS before this ticket starts, named as in `after` ([rules](#waiting-for-a-pass)) |
| `priority` | 0 to 100, higher first |
| `labels` | a list of texts |
| `touches` | files, folders or globs the ticket will change ([rules](landing.md)) |
| `source` | where the ticket came from ([fields](#where-a-ticket-came-from)) |
| `group`, `release` | the named sets the ticket belongs to ([use](#groups-and-releases)) |
| `base` | the branch the job clones from and the pull request targets; else its queue's, else the project's `base_branch` ([rules](ticket-queues.md#the-base-branch)) |
| `queue` | the queue the ticket is put in (`new` for a new, generated one); wins over the file's `queue` ([rules](#handing-tickets-over-with-their-queue)) |
| `tracker_priority` | the tracker's own priority word, such as `P1`; without `priority`, torca's follows it through the project's `tracker_priorities` |
| `external_ref` | your own id for the ticket, unique in the store; a ticket whose `external_ref` exists is not added again ([rules](#adding-a-file-again-and-fix-tickets)) |
| `push_to` | an existing branch the job pushes onto (fast-forward only), for a fix ticket; the job starts from its tip unless `start_ref` is given; with `touches` it gives a warning ([rules](#adding-a-file-again-and-fix-tickets)) |
| `delivers`, `from_ref` | `change` (default), `report` or `review`, and the base of the range a report or review reads ([keys](reports.md#delivers-start_ref-and-from_ref)) |
| `start_ref` | the branch, tag or revision the job starts from; a ticket with `push_to` and no `start_ref` starts from the `push_to` branch ([reports](reports.md#delivers-start_ref-and-from_ref)) |
| `model` | the model of the job; else the project's, else the one in `[defaults]` |
| `timeout_s`, `max_turns` | the job's time limit in seconds and its limit of turns |
| `publisher` | the publisher of a repository this ticket registers, when more than one could serve it; ignored when the repository is known |

Other keys are errors. A file is taken whole or not at all, and every problem is listed with its ticket and key.
Problems of shape (an unknown key, a wrong type) are listed first; the others once the shape is right.

The JSON schema is [`schemas/tickets-1.json`](schemas/tickets-1.json), for editors and agents that check as they write.
It covers the shape only, not what depends on your configuration.

## Waiting for a pass

A review that says BLOCK is finished work (`done`), so a plain `after` lets the tickets behind it start. A ticket that must start only after a PASS names the review in `after_pass` (a list like `after`; `torca ticket add --after-pass ID`, repeatable; `after_pass` in `--json -` lines and in `torca ticket edit --json -`). Every entry is also a prerequisite in `after`, and an edit of `after` cannot drop it.

- Only a ticket that delivers a `review` can be named; a ticket of another kind, or a ref of the file that is not a review, is refused.
- The prerequisite is met when the review is `done` with the verdict `pass`. After BLOCK, or a review that gave no verdict, the ticket keeps waiting, with the reason code `after_pass` and the text `waits for ticket 12 to pass; it said BLOCK` (`...; it gave no verdict`). A done review does not run again, so the fix is a new review that says which one it repeats (below). Without a repeat, a person must change what waits: edit `after_pass`. An id removed from `after_pass` stays in `after`. `work_stuck` counts such a ticket as stuck behind the review.
- A plain `after` of the same review starts on BLOCK too: use it for a ticket that fixes the findings.

### A new review that repeats an older one

When R1 said BLOCK, the work is fixed and a second review R2 says PASS, the ticket would still wait for R1. R2 says that it repeats R1: `repeats` on a ticket (`torca ticket add --delivers review --repeats ID`; `repeats` in a story file, a `--json -` line and the MCP `tickets_add`), an id, a ref of the file, or `ref:<external_ref>`.

- torca never guesses that R2 replaces R1 because both read the same branch: two reviews of one branch can look at different things, and one PASS would hide the other's BLOCK.
- `repeats` is only for `delivers: review`, and the named ticket must be a review of the same repository; it must exist or come earlier in the file. A review that repeats R1 cannot itself wait for a PASS of R1, or come after a ticket that still waits for one: it would wait for itself, so torca refuses it. One review can be repeated by several, one after another (R3 repeats R2 or R1).
- A ticket that waits in `after_pass` for R1 waits for the **newest review of the chain that is not `cancelled`**: the highest ticket id among the reviews that repeat R1, directly or through others (R1 itself when none does). That one must be `done` with the verdict `pass`. A newer BLOCK counts too, and a newer review that is not finished makes the ticket wait for it. If the newest is cancelled, the one before counts again.
- The plain `after` that `after_pass` adds stays: R1 itself must be `done`.
- Another review in `after_pass` is not affected by a repeat of R1.
- A ticket that has started is not stopped by a newer review.
- R1 itself must still be `done`: when it was cancelled, edit what waits for it.
- The reason names the review that counts: `waits for ticket 14 to pass (it repeats 12); it said BLOCK`. `torca queue show` proposes `torca ticket add --delivers review --repeats ID` instead of an edit of `after_pass`.
- `torca ticket show` prints `repeats:` and, on the older review, `repeated by:`; `--json` has `repeats` and (in `ticket show`) `repeated_by`.

A ticket can deliver a written report or review instead of a pull request: see [report and review tickets](reports.md).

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
same source. Imported [GitHub issues](../plugins/torca-tracker-github-issues/docs/github-issues.md) have their source filled in.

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

## Adding a file again, and fix tickets

A ticket of a story file may also give `external_ref`, `push_to`, `start_ref`, `timeout_s`, `max_turns` and
`publisher`, with the meaning and checks they have in a line of `torca ticket add --json -`. (`budget_usd` is not
one of them: a budget belongs to a queue, see [budgets](budgets.md).) `publisher` only counts for a repository
the file names by its address and that is not known yet: it picks the publisher when more than one could serve
the host, and tickets of one new repository must give the same one. For a known repository it is ignored.

```yaml
schema: torca.tickets/1
tickets:
  - ref: fix-header
    title: Fix the CSV export header
    project: api
    external_ref: export-fix-1     # the same file added again makes no second ticket
    push_to: add-csv-export        # the branch of the open pull request it fixes
    body: ...
```

- **Adding again is safe.** A ticket whose `external_ref` is in the store is not added and not changed (its state,
  text and queue stay); its id serves the `after` of the other tickets of the file. A file whose tickets all exist adds
  nothing: no queue, no batch (`batch` is `null`).
- The answer has, per ref, `id`, `created` (true or false) and `state`, in `refs` beside `tickets` (ref to id, as
  before).
- The same `external_ref` twice in one file is a problem of the file, and so is one that belongs to a ticket of another
  repository (the problem names that ticket).
- `after` also takes `ref:<external_ref>` for an existing ticket, as `torca ticket add --after ref:X` does.
- `push_to` makes a fix ticket: the job pushes onto that branch (fast-forward only). Without `start_ref` it starts
  from the tip of that branch, so its commits fast-forward it; a `start_ref` you give is kept. After its push the
  ticket is `in_review` while the branch has an open pull request, and `done` when that pull request is merged;
  without an open pull request it is `done` at its push. With `touches` the ticket would
  wait for the open ticket whose pull request it fixes, so the check gives a **warning** (the file can still be added).
- Fixes of one branch need no `after` between them. The intake pass starts only one ticket at a time that pushes onto
  a branch (`claimed`, `running` or `retry` holds it; `in_review` does not), so the next fix starts from the new tip
  and its push is a fast-forward. It waits with the reason `push_to`. Do not use `after` for this: a fix stays
  `in_review` until its pull request is merged, so the second fix would wait for the merge. Branch names are compared
  as git does, with or without `refs/heads/`.

## Looking before you write

Over MCP, `repos_list` gives each repository's base branch, queue and the defaults a ticket gets (model, timeout,
turns, budget) and whether it is paused; `queues_list` gives each queue's priority, weight, limit and counts; and
`plan_show` says what starts next and what is held back, with the reason (`code`, `text`, `ticket`, `path`) of each,
and says so when the last pass is old. They read what `torca repo list`, `torca queue list` and `torca plan` read.

After adding, `changes_since` tells the agent when its tickets are approved, started, in review, done, blocked or
requeued, and when they get a pull request, without asking for each ticket ([docs/mcp.md](mcp.md#changes-since-the-last-call)).

## What a ticket would wait for

`torca ticket add --from FILE --dry-run` (text and `--json`), the MCP tool `tickets_validate` and the answer of
`tickets_add` say, per ticket, what it would wait for. Nothing is stored, no event is written and no forge is called;
only the store and the Bridge's pauses are read. Each entry of `would_wait_for` has `kind`, `ticket` (a stored ticket's
id, else `null`), `ref` (a ticket of the same file, else `null`), `path` and `text`:

| `kind` | Meaning |
|---|---|
| `after` | a prerequisite that is not `done` yet: an id, `ref:<external_ref>`, or a `ref` of the file |
| `overlap` | a ticket of the same repository and base branch that is in flight (`claimed`, `running`, `in_review`, `retry`), or an earlier ticket of the same file, whose paths overlap yours; `path` is your first entry that overlaps |
| `push_to` | a ticket of the same repository that is `claimed`, `running` or `retry` and pushes onto the same `push_to` branch, or an earlier ticket of the same file with it; `ticket` or `ref` names it. A short wait |
| `ready_overlap` | a `held` or `ready` ticket with overlapping paths and the same or a higher priority: it may start first. A **hint**, its text starts with `hint:` |
| `paused` | an active pause that covers the repository (`repo:`), the ticket's queue, or everything |

The overlap is the rule of the intake pass ([landing](landing.md)): the same comparison of paths, the project's
`hold_on_overlap` (off: no `overlap` and no `ready_overlap`) and `shared` paths, and the same base-branch rule (a ticket
whose base is not known counts as the same). In a file, a ticket waits for the tickets before it with the same or a
higher priority, not for those after it.

`wait_notes` holds what the check cannot tell: a ticket without `touches` ("torca cannot tell what it overlaps"), and
pauses that could not be read (the Bridge was not reachable within 3 seconds). A `touches` entry that names a whole top
folder (`docs/`, `tests/**`) gives a warning: such a ticket waits for almost every other ticket of the repository.

## Handing tickets over with their queue

A planner can name the [ticket queue](ticket-queues.md) of the tickets it writes, so that one command hands the work
over and the queue is made on the way. torca names the queue of a piece of work, always with two random words such as
`white-snow`; a person describes it with tags. So `queue` is `new`, or the name of a queue that exists, or an object
with the details of `torca queue add`:

```yaml
schema: torca.tickets/1
queue: { priority: high, weight: 2, max_running: 4 }   # a new queue (`name: new`) for every ticket without its own
tickets:
  - ref: export
    title: Add CSV export
    project: api
    body: ...
  - ref: docs
    title: Document the export
    project: api
    queue: white-snow             # a queue that exists; its own value wins; the file's is not merged into it
    body: ...
```

```sh
echo '{"title": "Add CSV export", "repo": "api", "external_ref": "x1", "queue": "white-snow"}' | torca ticket add --json -
torca ticket add "Add CSV export" --repo api --queue white-snow
```

- `name` (`new`, or left out: the same), `priority` (`high`, `normal`, `low`), `weight` (1 or more), `max_running` (a number, or `"none"`) and `base`
  (a branch name: the [base branch](ticket-queues.md#the-base-branch) of the queue's tickets) follow `torca queue add`.
  `ticket add --queue NAME` takes a name only.
- **A hand-over never chooses the name of a new queue.** A name that no queue has (an old name within its 30 days, or
  the id, counts as that queue; an open or closed queue is found) is refused, and nothing is made: no queue, and no
  ticket of that file or line. The error names the closest queue when there is one, and says: leave the queue out of
  a story file, or use `new`, for a new queue. The details are used for a new queue only (`new`, or the object form
  without `name`); it is made in the same transaction as the ticket, so a refused ticket or file leaves no queue.
- **Adding tickets later** works with the name the first answer gave; a closed queue opens again. A file that is added
  again and whose tickets all exist is not refused because of its queue.
- **An existing queue is never changed.** Details that differ from its own are not applied; the answer says
  `settings_kept`, and the text form says so too. This holds for `tags` too (`queue: {tags: [checkout, q1]}`, or
  `ticket add --queue new --tag checkout`): they say what the queue is about and decide nothing; see
  [Tags](ticket-queues.md#tags).
- The ticket is put in the queue as `torca queue assign <q> --ticket <id>` does it (same table, same event). A ticket
  that already exists (same `external_ref`) is left where it is and makes no queue; see
  [Adding a file again](#adding-a-file-again-and-fix-tickets).
- Without `queue` every call makes one new queue for all its tickets, see
  [a queue with a generated name](#a-queue-with-a-generated-name) below. The exception is a repository that a person
  gave a queue (`torca queue assign <q> --project <p>`): its tickets go there.
- A queue made this way is marked as made by a hand-over, so it
  [closes by itself](ticket-queues.md#closing-a-queue) only when all its tickets are done or cancelled. A later ticket that names a closed queue opens it again, keeps its settings and says `created: false`. A queue made with `torca queue add` is a standing queue: it never closes by itself.
- `--dry-run` reports a bad detail, or a name no queue has, like any other problem and makes
  nothing.

**The answer.** `--json` gives each ticket's `queue` (its name), and once per call `queues`: `[{"name": …, "created":
true|false}]`, with `"settings_kept": true` when details were given for a queue that existed. For `ticket add --json -`
the last line is `{"queues": [...]}`, always printed when a line was added. For a story file the answer has
`ticket_queues` (ref to queue name) next to `tickets`, and `queues`. The text form prints `made queue <name>` once per
queue made (`queue <name>` for one that existed) and how to put more tickets in it:
`torca ticket add ... --queue <name>`.

### A queue with a generated name

For one piece of work that should not hide among everything else, let torca make the queue and draw its name
(`misty-otter`, as `torca queue add` does):

```yaml
schema: torca.tickets/1
queue: new                       # or { priority: high }, the same as { name: new, priority: high }; or `queue: new` on single tickets
tickets: [...]
```

```sh
echo '{"title": "Add CSV export", "repo": "api", "queue": "new"}' | torca ticket add --json -
torca ticket add "Add CSV export" --repo api --queue new
```

- **`queue: new`** (`new` is a reserved name, so no queue has it) asks for a new queue with a generated name. It works
  for a story file, for one of its tickets, for a line of `ticket add --json -` and for `ticket add --queue new`. All
  tickets of one call that say `new` share **one** queue. In the object form the details of the first ticket that gives
  any count; different details in the same call are an error of the file (story file) or of that line (JSON lines).
  In JSON lines, give the details on the first line without a named queue: when an earlier line made the queue without
  details, a later line's ticket still goes there, and the answer says `settings_kept` (the details were not applied).
  A drawn name that is taken is never used.
- **A call without a queue** (a single `ticket add`, a story file also with one ticket, the lines of one
  `ticket add --json -` and the MCP tool `tickets_add`) makes **one** new queue for all the tickets it adds, as if
  they had said `new`. The exception is a ticket whose repository was given a queue by a person (`torca queue assign
  <q> --project <p>`): it goes there, because that is a person's choice. There is no default queue to choose.
- **A program that sends tickets in many calls must name the queue** from its second call on, else it makes a queue
  for every call. Take the name from the first answer (`queue`, or `queues`) and send it in each later call:

  ```sh
  torca --json ticket add "First" --repo api        # the answer names the new queue, for example white-snow
  torca ticket add "Second" --repo api --queue white-snow
  echo '{"title": "Third", "repo": "api", "queue": "white-snow"}' | torca ticket add --json -
  ```

  The queue closes by itself when all its tickets are done or cancelled; a later ticket that names it opens it again.
- **Adding the file again.** When tickets of the file exist already and all of them are in one queue that a hand-over
  made, the new tickets of the file (also those that say `queue: new`) join that queue. When they are in more than one
  queue, or in one a person made, a new queue is made. A file whose tickets all exist makes no queue.
- The queue is made in the transaction of the tickets (a refused file leaves none) and counts as made by a hand-over,
  so it closes by itself when all its tickets are done or cancelled.
- The answer names the queue as for a named one: `queues` with `"created": true`, `ticket_queues`, and the text
  `made queue <name>`. `--dry-run` and the MCP tool `tickets_validate` say that a new queue would be made and which
  tickets go in it (`new_queue` on those tickets, and the list of their refs), without a name, and make nothing.

## Changing a waiting ticket

A ticket that is `held` or `ready` can be changed; it keeps its number, so every reference to it stays true. Cancel
and add it again only to start over.

```sh
torca ticket edit 12 --title "Add CSV and JSON export" --touches src/export/ --touches docs/
torca ticket edit 12 -F new-text.md
torca ticket edit 12 --after 9 --after ref:schema --model fast
torca ticket edit 12 --queue docs-work --base release/2
torca ticket edit 12 --touches none --after none --base none     # clear them
printf '%s\n' '{"id": 12, "title": "New title"}' '{"id": 13, "after": "none"}' | torca ticket edit --json -
```

- Fields: `--title`, `--body` or `-F/--body-file`, `--touches` and `--after` (each *replaces* the list; `none` clears
  it), `--model`, `--queue` and `--base` (`none` clears it). A field left out stays. A `--json -` line is an object
  with `id` and the same fields (`"touches": []` or `"none"` clears; `"base": null` clears).
- Once the ticket is claimed or later (running, in review, done, cancelled) the edit is refused and the message names
  the state. The check and the write are one transaction, so a ticket that intake claims at the same moment is either
  edited first or refused.
- The same checks as `ticket add` apply: the text keeps the `## ` sections of `[tickets] required_sections` and
  `[intake] max_body_bytes`, `--after` names tickets that exist, never itself and never closes a cycle, and
  `--queue` must be a queue that exists (an edit never makes one). A ticket that waited for a ticket you removed from
  `--after` starts at the next intake pass.
- One ticket event records who and when, and for `title`, `touches`, `after`, `model`, `queue` and `base` the old and
  new value. For the text it records only that it changed and the old and new length, never the text. An edit that
  gives every field the value it already has changes and writes nothing.
- A ticket keeps the base it resolved to when it was first claimed ([the base branch](ticket-queues.md#the-base-branch)),
  so a new `--base` does not change a ticket that was claimed once and came back; `ticket requeue --reset` takes it
  again.
- The web record follows the normal path: the ticket's text is sent again only when it changed.
