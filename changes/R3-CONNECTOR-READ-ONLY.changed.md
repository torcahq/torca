`torca cloud run` now opens the Bridge's store read-only (SQLite `mode=ro` and `query_only`): it never creates,
migrates or writes it. A missing store, or one with another schema version, is a clear error; run the same torca
version as the Bridge.
