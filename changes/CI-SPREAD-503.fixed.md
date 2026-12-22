The integration test of two workers sharing a batch no longer fails when the busy test server answers 503 to a new run: it asks again with an idempotency key. (CI-SPREAD-503)
