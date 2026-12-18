`prefect_io.read_run_logs(run_id, offset=0, limit=None)` reads a run's log from a line offset, and
`prefect_io.read_run_log_tail(run_id, lines)` reads its last lines (the fake Prefect double has both). With the
defaults `read_run_logs` returns every line, as before. Prefect orders lines by time, so a line that arrives late
can shift later offsets; a reader that follows a log re-reads `LOG_OVERLAP` lines and drops those it has.
