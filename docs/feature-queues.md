# A queue is one piece of work

Use one queue for one piece of work, such as a feature, however many repositories it touches. This page shows how,
with one example. The settings of a queue are in [ticket queues](ticket-queues.md) and the format of a story file in
[writing tickets](writing-tickets.md).

## What each word means

- **Queue**: wraps all the tickets of one piece of work, over any number of repositories. It has a priority, a share
  and a limit, and it shows how far the work is.
- **Group**: an optional label for tickets that belong together, such as a story (`group: CHK-1`). A group is only a
  label today: it has no policy of its own and is not tied to one queue. Its tickets may be in different queues.
- **Route**: says what a machine must have to run a ticket.
- **The Bridge decides what starts.** No ticket names a machine.

## An example: a feature over two repositories

A feature needs an endpoint in `api` and a button in `web`. Write one story file, `story.yaml`. It has two
repositories, one new queue with two tags, two groups, and a ticket that waits for another:

```yaml
schema: torca.tickets/1
queue:
  tags: [checkout, q1]
tickets:
  - ref: api-export
    title: Add the export endpoint
    project: api
    group: CHK-1
    body: |
      ## Why

      The web page needs data to show.

      ## What to build

      An endpoint that returns the orders as CSV.

      ## Tests

      A test for the columns.
  - ref: web-export
    title: Add the export button
    project: web
    group: CHK-2
    after: [api-export]
    body: |
      ## Why

      People want to click, not call.

      ## What to build

      A button on the orders page that calls the endpoint.

      ## Tests

      A test that the button asks for the file.
```

`api` and `web` are repositories torca knows (`torca repo list`; a new one is `torca repo add owner/api --name api`, for
an address a `[publishers.*]` of [configuration](configuration.md) serves). Add the tickets, approve them and look at
the queue:

```sh
torca ticket add --from story.yaml --dry-run
torca ticket add --from story.yaml
torca ticket approve --batch <batch>
torca queue show <queue>
```

- `--dry-run` checks the file and adds nothing.
- The second command adds both tickets, held, and answers with the batch and the name of the new queue, for example
  `made queue mild-thistle`.
- `approve --batch` lists the held tickets and asks once (`--yes` skips the question when there is no terminal).
  Nothing runs before that.
- `queue show` prints the queue's settings, its tags, how many tickets are running, ready, held, in review, blocked
  and stuck, and its history. `web-export` is `ready` but does not start until `api-export` is done.

To follow one story: `torca group show CHK-1`.

## Names and tags

torca names every queue of a piece of work with two random words, such as `white-snow`. Nobody chooses the name.
**Tags** say what the queue is about and let you find it:

```sh
torca queue list --tag checkout
torca queue tag add mild-thistle design
torca queue tag rm mild-thistle design
```

Tags never change what runs. See [Tags](ticket-queues.md#tags).

To add tickets to the queue later, send the name torca answered:

```sh
torca ticket add "Fix the date format" --project web --queue mild-thistle
```

A closed queue opens again when a ticket is added to it.

## The life of a queue

| State | What it means | What to do |
|---|---|---|
| open | it has tickets that are not done or cancelled, or a person made it | nothing; it runs by its share |
| needs attention | `queue list` and `queue show` say so when a ticket is `blocked`, or a ready ticket waits for a ticket that is blocked or cancelled (it is `stuck`) | `queue show` names the tickets that hold the queue up, with the command that helps: `torca ticket requeue <id>`, or `torca ticket edit <id> --after ...` to drop a cancelled prerequisite. A blocked ticket nobody wants can be cancelled with `torca ticket cancel <id>` |
| closed | every ticket is done or cancelled | nothing; a new ticket in it opens it again |

A queue made by adding tickets closes by itself when all its tickets are done or cancelled. A closed queue and its
tickets stay in the store: `torca queue list --all` and `torca queue show <queue>` still show them. Details are in
[Closing a queue](ticket-queues.md#closing-a-queue).

## When no queue is named

Each call that adds tickets without a queue makes a new queue for its tickets. A program that adds tickets in many
calls must send the name torca answered from its second call on, or it makes one queue for every call:

```sh
torca --json ticket add "First" --project api
torca ticket add "Second" --project api --queue <name from the answer>
```

There is no default queue. The answer of the first call has the name (`queue`, and `queues` with `"created": true`).

## Queues that stay open

`torca queue add` makes a queue that never closes by itself, for work that does not end, such as small repairs:

```sh
torca queue add --tag repairs
torca ticket add "Fix the typo" --project web --queue <name>
```

torca draws the name; the tag `repairs` is how you find it again.

## How big a queue should be

A queue is a feature or a milestone, not every story. Each queue gets a share of the machines, so a queue for every
story splits the machines into many small parts and a queue for a whole repository makes unrelated work wait for
each other. Put stories in groups; put one feature or milestone in one queue.
