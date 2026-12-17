`torca up` can use PostgreSQL (local, Neon or any other) for its Prefect server: set `[prefect] database_url` to a secret reference such as `env:TORCA_PREFECT_DATABASE_URL`, see `docs/up.md`.
