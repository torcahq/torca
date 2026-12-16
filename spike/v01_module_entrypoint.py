"""V1: a deployment whose entrypoint is a module path (``pkg.mod:flow``) with no pull steps runs
on a ``process`` pool, executed by a worker that imports the flow from an installed package."""

from __future__ import annotations

import asyncio
import textwrap
import traceback
from pathlib import Path

from _server import (
    Recorder,
    Server,
    await_until,
    deploy,
    ensure_pool,
    one_line,
    prefect_server,
    write_result,
)

VID = "V1"
POOL = "spike-v1"
PKG_SOURCE = """
from prefect import flow


@flow(name="spike-v1-hello")
def hello(who: str = "world") -> str:
    import spikepkg
    print(f"hello {who} from {spikepkg.__file__}")
    return who
"""


def make_package(root: Path) -> Path:
    """A package outside the repo and outside the worker's cwd: stands in for installed torca."""
    pkg = root / "site" / "spikepkg"
    pkg.mkdir(parents=True)
    (pkg / "__init__.py").write_text("")
    (pkg / "flows.py").write_text(textwrap.dedent(PKG_SOURCE))
    return root / "site"


async def scenario(server: Server, rec: Recorder) -> bool:
    site = make_package(server.home)
    async with server.client() as client:
        await ensure_pool(client, POOL)
        dep_id = await deploy(
            client, "spike-v1-hello", "module", "spikepkg.flows:hello", POOL, parameters={}
        )
        dep = await client.read_deployment(dep_id)
        rec(
            "deployment:",
            {
                "entrypoint": dep.entrypoint,
                "pull_steps": dep.pull_steps,
                "path": dep.path,
                "storage_document_id": dep.storage_document_id,
            },
        )

        # The worker finds the package only through PYTHONPATH (like an installed package);
        # its cwd is the temp PREFECT_HOME, which does not contain the package.
        server.start_worker(POOL, "w1", extra_env={"PYTHONPATH": str(site)})

        from prefect.deployments import run_deployment

        run = await run_deployment(dep_id, parameters={"who": "spike"}, timeout=0, as_subflow=False)
        rec("submitted run", str(run.id))

        async def finished() -> object:
            fr = await client.read_flow_run(run.id)
            return fr if fr.state and fr.state.is_final() else None

        fr = await await_until(finished, 120, what="the run to finish")
        rec("final state:", fr.state.type.value, fr.state.name, "| message:", fr.state.message)
        rec(
            "run work_queue_name:", fr.work_queue_name, "| worker infra pid:", fr.infrastructure_pid
        )
        log = server.log("worker-w1.log")
        hello_lines = [ln for ln in log.splitlines() if "hello spike from" in ln]
        for ln in hello_lines[:2]:
            rec("worker log:", ln.strip())
        ok = fr.state.is_completed() and bool(hello_lines)
        if not ok:
            rec("worker log tail:\n" + "\n".join(log.splitlines()[-30:]))
        return ok


def main() -> None:
    rec = Recorder()
    ok = False
    try:
        with prefect_server() as server:
            ok = asyncio.run(scenario(server, rec))
    except Exception:
        rec("error:", traceback.format_exc())
    write_result(
        VID,
        "Module entrypoint without pull steps on a process pool",
        "CONFIRMED" if ok else "FAILED",
        assumption="Deployment entrypoint can be a module path with no pull steps on a process "
        "pool (SPEC §8.2).",
        what_was_run="""
1. Temporary server; `process` work pool `spike-v1`.
2. A package `spikepkg` with `flows.py` (flow `hello`) is written to `<tmp>/site/`, outside the
   repo and outside the worker's working directory. The worker gets it only through `PYTHONPATH`,
   which is how an installed `torca` package is seen by the worker's flow-run subprocess.
3. Deployment `spike-v1-hello/module` with `entrypoint="spikepkg.flows:hello"`, `pull_steps=[]`,
   no storage, no `path`.
4. `prefect worker start --pool spike-v1 --type process`; one `run_deployment(..., timeout=0)`;
   wait for a final state and look for the flow's print in the worker log.
""",
        calls="""
```python
flow_id = await client.create_flow_from_name("spike-v1-hello")
dep_id = await client.create_deployment(
    flow_id=flow_id,
    name="module",
    entrypoint="spikepkg.flows:hello",
    work_pool_name="spike-v1",
    pull_steps=[],
    parameters={},
)
run = await run_deployment(dep_id, parameters={"who": "spike"}, timeout=0, as_subflow=False)
fr = await client.read_flow_run(run.id)  # poll until fr.state.is_final()
```
Worker: `prefect worker start --pool spike-v1 --type process --name w1` with
`PYTHONPATH=<tmp>/site`.
""",
        observed=(
            "The worker imported `spikepkg.flows:hello` from the module path and the run reached "
            "Completed. No pull step, storage block or `path` is needed. Note that "
            "`create_deployment(pull_steps=[])` is stored as an empty list; the flow name "
            "registered with `create_flow_from_name` must match the `@flow(name=...)` so the UI "
            "groups runs correctly."
            if ok
            else "The run did not complete with a module entrypoint and no pull steps; see "
            "evidence."
        ),
        evidence=rec.text,
        fallback=None
        if ok
        else "Shim directory + `prefect.deployments.steps.set_working_directory` pull step to "
        "`~/.local/share/torca/flows`, into which `worker install` writes a three-line shim file "
        "per flow (SPEC §8.2).",
    )
    print("CONFIRMED" if ok else "FAILED: " + one_line(rec.lines[-1] if rec.lines else "no output"))


if __name__ == "__main__":
    main()
