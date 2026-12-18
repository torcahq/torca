"""Which host took each job run, as the gateway saw it (``docs/github-app.md``, GH-LEASE).

A row is written when a host's own request through the gateway moved the run to Pending or
Running and Prefect accepted it; the first such host keeps the run. The index on ``events`` finds
a job's lifecycle events by its key.
"""

STATEMENTS: tuple[str, ...] = (
    "CREATE TABLE run_claims ("
    " flow_run_id TEXT PRIMARY KEY,"
    " host TEXT NOT NULL,"
    " claimed_at TEXT NOT NULL)",
    "CREATE INDEX run_claims_claimed_at ON run_claims (claimed_at)",
    "CREATE INDEX events_job_key ON events (job_key, type)",
)
