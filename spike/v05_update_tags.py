"""V5: a running flow adds a tag (``torca-host:<name>``) to its own run with
``client.update_flow_run(tags=…)``. Is the tag visible (and filterable) while the run is Running,
and is it still there after the run is Completed?"""

from __future__ import annotations

import time
import traceback
from pathlib import Path
from typing import Any

from _server import Recorder, Server, one_line, prefect_server, table, wait_until, write_result
from prefect import flow

VID = "V5"
POOL = "spike-v5"
HOST_TAG = "torca-host:host-a"


@flow(name="spike-v5-tags", persist_result=False)
def tag_self(release_file: str) -> str:
    from prefect import get_client
    from prefect.context import get_run_context

    fr = get_run_context().flow_run  # type: ignore[union-attr]
    with get_client(sync_client=True) as client:
        current = client.read_flow_run(fr.id)
        client.update_flow_run(fr.id, tags=sorted({*current.tags, HOST_TAG}))
    # Stay Running until the script has looked at the run from outside.
    deadline = time.monotonic() + 60
    while not Path(release_file).exists() and time.monotonic() < deadline:
        time.sleep(0.2)
    return "done"


def scenario(server: Server, rec: Recorder) -> dict[str, bool]:
    from prefect import get_client
    from prefect.client.schemas.actions import WorkPoolCreate
    from prefect.client.schemas.filters import FlowRunFilter, FlowRunFilterTags

    release = server.home / "release"
    facts: dict[str, bool] = {}
    with get_client(sync_client=True) as client:
        client.create_work_pool(WorkPoolCreate(name=POOL, type="process"))
        flow_id = client.create_flow_from_name("spike-v5-tags")
        dep_id = client.create_deployment(
            flow_id=flow_id,
            name="pool",
            entrypoint="v05_update_tags:tag_self",
            work_pool_name=POOL,
            pull_steps=[],
        )
        server.start_worker(POOL, "host-a")
        fr = client.create_flow_run_from_deployment(
            dep_id, parameters={"release_file": str(release)}, tags=["torca", "torca-key:k1"]
        )
        rec("created run with tags", sorted(fr.tags))

        def tagged_while_running() -> Any:
            r = client.read_flow_run(fr.id)
            ok = r.state and r.state.is_running() and HOST_TAG in r.tags
            return r if ok else None

        running = wait_until(tagged_while_running, 90, what="the tag on the Running run")
        rec("while Running:", running.state.name, sorted(running.tags))
        found = client.read_flow_runs(
            flow_run_filter=FlowRunFilter(tags=FlowRunFilterTags(all_=[HOST_TAG]))
        )
        rec(f"read_flow_runs(tags all_=[{HOST_TAG!r}]) ->", [str(r.id)[:8] for r in found])
        facts["visible_while_running"] = True
        facts["filterable_while_running"] = [r.id for r in found] == [fr.id]
        facts["original_tags_kept"] = {"torca", "torca-key:k1"} <= set(running.tags)
        release.touch()

        def final() -> Any:
            r = client.read_flow_run(fr.id)
            return r if r.state and r.state.is_final() else None

        done = wait_until(final, 60, what="final state")
        rec("after final state:", done.state.name, sorted(done.tags))
        facts["kept_after_completed"] = done.state.is_completed() and HOST_TAG in done.tags
    rec("facts:", facts)
    return facts


def main() -> None:
    rec = Recorder()
    facts: dict[str, bool] = {}
    try:
        with prefect_server() as server:
            facts = scenario(server, rec)
    except Exception:
        rec("error:", traceback.format_exc())
    ok = bool(facts) and all(facts.values())
    tbl = table(
        ["Question", "Answer"],
        [
            [
                "The tag added by the running flow is visible on the run while it is Running?",
                facts.get("visible_while_running"),
            ],
            [
                "`read_flow_runs` with a tag filter finds the run by the new tag while Running?",
                facts.get("filterable_while_running"),
            ],
            [
                "The submit-time tags (`torca`, `torca-key:…`) are kept (the call sends the full "
                "list)?",
                facts.get("original_tags_kept"),
            ],
            [
                "The tag is still there after the run is Completed (the engine does not overwrite "
                "tags)?",
                facts.get("kept_after_completed"),
            ],
        ],
    )
    observed = f"""
{tbl}

`update_flow_run(tags=…)` replaces the whole tag list, so the flow must read the current tags
first and send the union.
"""
    write_result(
        VID,
        "A running flow adds a tag to its own run",
        "CONFIRMED" if ok else "FAILED",
        assumption="`client.update_flow_run(tags=…)` works on a running flow run (SPEC §8.3: the "
        "job flow adds `torca-host:<name>` to its own run).",
        what_was_run=f"""
Temporary server, `process` pool `{POOL}`, deployment `spike-v5-tags/pool`, one worker. A run is
created with tags `torca`, `torca-key:k1`. The flow reads its run, adds `{HOST_TAG}` with
`update_flow_run`, then stays Running until the script has read the run (and filtered by the new
tag) from outside; then it returns and the final tags are read.
""",
        calls="""
```python
from prefect import get_client
from prefect.context import get_run_context

flow_run = get_run_context().flow_run
with get_client(sync_client=True) as client:
    current = client.read_flow_run(flow_run.id)
    client.update_flow_run(flow_run.id, tags=sorted({*current.tags, "torca-host:<name>"}))

# Bridge side (reconciler, UI filter):
client.read_flow_runs(
    flow_run_filter=FlowRunFilter(tags=FlowRunFilterTags(all_=["torca-host:<name>"]))
)
```
""",
        observed=observed,
        evidence=rec.text,
        fallback=None if ok else "The host is taken from the host report (`running: [job_key…]`).",
    )
    print(
        "CONFIRMED"
        if ok
        else "FAILED: " + one_line(str(facts or (rec.lines[-1] if rec.lines else "no output")))
    )


if __name__ == "__main__":
    main()
