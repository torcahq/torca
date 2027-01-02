# Report and review tickets

Most tickets end as a pull request. A ticket can instead ask for **a written answer**: a report ("how does intake pick
the next ticket?") or a review ("is the change on branch `x` safe to land?"). The agent reads the repository and
answers in its final message. torca keeps the answer on the ticket. [What "pushes nothing" means](#what-pushes-nothing-means)
says exactly what torca promises about that, and what it cannot.

## `delivers`, `start_ref` and `from_ref`

| Key | Meaning |
|---|---|
| `delivers` | `change` (default: a pull request), `report` (a written answer) or `review` (an answer with a verdict line: `VERDICT: PASS` or `VERDICT: BLOCK` on a line of its own, anywhere outside code blocks; the prompt asks for it first. A wrapped line such as `**VERDICT: PASS**` does not count) |
| `start_ref` | the commit the job's clone starts from, as for any ticket; left out, the tip of the base branch (of the `push_to` branch for a ticket that has one) |
| `from_ref` | only for a report or review: the base of the range it reads. The agent is told to read `git log -p from_ref..HEAD`, where HEAD is `start_ref` |

To review a branch, set `start_ref` to the branch and `from_ref` to the branch it forks from. `from_ref` with
`delivers: change`, and `push_to` or `touches` with a report or review, are refused: such a ticket changes nothing.

`delivers` and `from_ref` can be given in a story file, with `torca ticket add --delivers/--from-ref`, in a `--json -`
line, and in `torca ticket edit` (before the ticket's first run).

## A story file with a review

```yaml
schema: torca.tickets/1
tickets:
  - ref: review-cache
    title: Review the cache change
    repo: example-org/app
    delivers: review
    start_ref: feature/cache
    from_ref: main
    body: |
      ## Why

      The cache change touches every read path.

      ## What to build

      A review of the commits on `feature/cache` since `main`.

      ## Tests

      The report starts with VERDICT: PASS or VERDICT: BLOCK.

  - ref: ship-cache
    title: Document the cache
    repo: example-org/app
    after_pass: [review-cache]
    body: |
      ## Why

      Users need to know what the cache keeps.

      ## What to build

      A section in the user guide.

      ## Tests

      The docs build passes.
```

`ship-cache` waits until `review-cache` is `done` with the verdict PASS ([waiting for a
pass](writing-tickets.md#waiting-for-a-pass)). Check the file first with `torca ticket add --from FILE --dry-run`.

## States and verdict

| What the job does | The ticket |
|---|---|
| a report with an answer | `done`; the answer is kept |
| a review with a `VERDICT: PASS` line (the prompt asks for it as the first line) | `done`, verdict PASS |
| a review with a `VERDICT: BLOCK` line | `done`, verdict BLOCK, and the ticket is flagged for attention |
| no answer (the agent's final message is empty) | `blocked` |
| a review with no `VERDICT:` line outside code blocks, or with both PASS and BLOCK | `blocked`; the answer is kept, with no verdict |

A BLOCK is finished work: a plain `after` on the review lets the tickets behind it start, and `after_pass` keeps them
waiting until a new review that `repeats` it (`--repeats ID`) says PASS ([a new review that repeats an older
one](writing-tickets.md#a-new-review-that-repeats-an-older-one)). A blocked ticket is looked at by a person like any other ([queues](queues.md)).

## The 8 KB limit

The answer is kept up to 8 KB. A longer one is cut and ends with the mark `…[truncated]`. The agent is told the limit
in its prompt, so ask for the findings most severe first.

## Reading the report back

- `torca ticket show N` prints the report (and "(cut at 8 KB)" when it was cut) and the verdict.
- `torca --json ticket show N` has a `report` object: `text`, `commit`, `from_ref`, `truncated`, `run`, `at`.
- `ticket show` prints `repeats:` (the review this one repeats) and `repeated by:`; `--json` has `repeats` (also in `ticket list`) and `repeated_by`.
- `ticket show` prints the flags (`DECIDE:`, `GAP:`) of the newest run as `flag: ...` and those of earlier runs after them as `flag (run 1, earlier): ...`. The newest run is the last one that recorded a flag or ended as a counted attempt; a run that still works, was lost, or only merged the base does not count. A flag whose run is not known is printed as `flag: ...`. `--json` keeps `flags` (texts, in the order recorded) and adds `flags_by_run`: `{run, text, current}`, current ones first, `run` `null` when not known. `ticket list`, the cloud records and the MCP answer are unchanged.
- `ticket list` and the MCP `tickets_list` carry `delivers` and `verdict`.
- Over [MCP](mcp.md), `ticket_show` with `include: ["report"]` adds the report; the text comes back as untrusted text.

## The prompt

A report or review ticket does not use the project's `prompt.template`: torca builds its own prompt. The project's
`prompt.append` is added at the end. `[tickets] required_sections` applies to these tickets too, so a report ticket
needs the same `## ` headings as any other.

## What "pushes nothing" means

- torca never pushes or opens a pull request for these jobs.
- The agent's environment holds no forge token.
- With a GitHub App the token lent for the job is read-only.
- torca cannot stop an agent from using credentials the worker's OS user can read (SSH keys, a `gh` login, a
  credential store, token files). `bwrap` keeps the file system read-only but readable and shares the network.
- The project's `after_job` commands run as for any job.
- Only the forge (branch protection, a read-only token or key on that worker) makes a push impossible.

An agent runs without a sandbox by default ([sandbox modes](security.md#sandbox-modes)). If a push by a report job
would be a problem, protect the branches on the forge and give the worker's user no key that can write.
