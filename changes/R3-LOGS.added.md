`torca cloud run` answers `log:<run key>` topics: with `logs` shared, it sends the Prefect log of a run someone
watches in the UI from the offset the service asks for, in chunks of at most 64 KB and at most four calls per run and
sync, and marks the end of a finished run. It also sends the last 200 lines of each run that ends badly, once (the
runs sent are kept in `cloud-state.json`). Runs of another installation are refused, every line passes the stream
redactor (secrets split across lines or chunks included), and without `logs` shared topics are logged once and
ignored. Requests are still never run.
