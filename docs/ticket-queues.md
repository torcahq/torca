# Ticket queues

A **ticket queue** is a named line of ready tickets, with the policy for that line: its priority, its share and its
limit. People make, name and change queues while work runs, so torca keeps them in the Bridge's store, not in
`torca.toml`.

> **Not yet in effect.** This version stores and manages queues only. **Priority, share and limit take effect with a
> later torca version**; until then the order in which tickets start is the same as before.

A ticket queue is not one of Prefect's work queues `<route>@<runner>` ([queues](queues.md)); those stay as they are.
A **route** says what a machine must have; a **queue** says in which order and how many.

## What a queue has

| Setting | Values | Default |
|---|---|---|
| name | lower-case letters, digits and single hyphens, starting with a letter; at most 32 characters | made up |
| priority | `high`, `normal`, `low` | `normal` |
| weight | 1 or more; the queue's share is its weight against the weights of all queues | `1` |
| max running | a number, or `none` for no limit | `none` |

Every queue also has an id such as `q_k3x9ab`. It never changes and is never used again. Every command takes a
queue's name, an old name (see [Renaming](#renaming)) or its id.

The names `new`, `all`, `any`, `none`, `queue` and `held` are reserved. `default` is allowed for the default queue only.

## After an upgrade nothing changes

When the Bridge reads its config, each route in it gets one queue of the same name, with priority `normal`, weight 1
and no limit. The queue of the route `default` (or, if there is none, of `[defaults] route`) is the **default
queue**. A route added later gets its queue the same way. A route name that is not a valid queue name is turned
into one (`Big_Mem` becomes `big-mem`). A queue that a person renamed or deleted is never brought back.

## Which queue a ticket is in

1. the queue a person moved the ticket to (`torca queue assign <q> --ticket <id>`), else
2. its project's queue (`torca queue assign <q> --project <p>`), else
3. the queue made from its route, else
4. the default queue.

## Commands

```
torca queue list
torca queue show gpu
torca queue add
torca queue add nightly --priority low --weight 2 --max-running 1
torca queue set nightly --max-running none
torca queue set nightly --default
torca queue rename nightly overnight
torca queue assign overnight --project api --project web
torca queue assign overnight --ticket 42
torca queue rm overnight
torca queue restore overnight
```

Each takes `--json`, and works through the [remote CLI](remote-cli.md) (`torca --on <bridge> queue list`).

- `list` shows each queue's name, priority, share, limit, projects, and its running, ready and held tickets.
- `show` adds the queue's id, route, old names and its history.
- `add` without a name makes one up from an adjective and a noun, such as `misty-otter`.
- `assign --ticket` moves a ticket only while it is held or ready.

Every change is one queue event (who, when, what, the old and the new value), shown by `show`. A change to the value
a queue already has writes nothing.

## Renaming

The id stays. The old name keeps working for 30 days: every command accepts it and prints `now called <new>`, and no
other queue can take it in that time.

## The default queue

There is always exactly one default queue. It can be renamed and changed, but not deleted.
`torca queue set <q> --default` makes another queue the default. A queue named `default` must be renamed before
another queue becomes the default, since only the default queue may have that name.

## Deleting and restoring

`torca queue rm <q>` deletes a queue. Its projects and the tickets moved into it go to the default queue. Running jobs
are not touched.

`torca queue restore <q>` within 7 days brings back the queue's id, name and settings, the projects that are still in
the default queue, and the moved tickets that have not started. The name stays reserved in that time.

## Backups

`torca backup` and `torca restore` keep the queues: they are part of the store.
