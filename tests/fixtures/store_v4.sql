BEGIN TRANSACTION;
CREATE TABLE events (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ts TEXT NOT NULL,
            type TEXT NOT NULL,
            job_key TEXT,
            ticket_id INTEGER,
            dedup_key TEXT UNIQUE,
            data_json TEXT NOT NULL
        );
CREATE TABLE notifications (
            dedup_key TEXT PRIMARY KEY,
            last_sent_at TEXT NOT NULL,
            count INTEGER NOT NULL
        );
CREATE TABLE quota_windows (
            account TEXT NOT NULL,
            window TEXT NOT NULL,
            utilization REAL NOT NULL,
            resets_at TEXT,
            seen_at TEXT NOT NULL,
            PRIMARY KEY (account, window)
        );
CREATE TABLE schema_version (version INTEGER NOT NULL);
INSERT INTO "schema_version" VALUES(4);
CREATE TABLE ticket_events (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ticket_id INTEGER NOT NULL REFERENCES tickets (id),
            ts TEXT NOT NULL,
            kind TEXT NOT NULL CHECK (
                kind IN ('comment', 'claim', 'release', 'state', 'link', 'reset', 'flag')
            ),
            body TEXT NOT NULL,
            dedup_key TEXT UNIQUE,
            data_json TEXT NOT NULL
        );
CREATE TABLE tickets (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            project TEXT NOT NULL,
            repo TEXT,
            title TEXT NOT NULL,
            body TEXT NOT NULL,
            labels_json TEXT NOT NULL,
            priority INTEGER NOT NULL CHECK (priority BETWEEN 0 AND 100),
            state TEXT NOT NULL,
            runs INTEGER NOT NULL DEFAULT 0,
            attempts INTEGER NOT NULL DEFAULT 0,
            infra_failures INTEGER NOT NULL DEFAULT 0,
            claim_id TEXT,
            external_ref TEXT UNIQUE,
            start_ref TEXT,
            push_to TEXT,
            branch TEXT,
            pr_url TEXT,
            cost_usd REAL,
            created_by TEXT NOT NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        , after_json TEXT NOT NULL DEFAULT '[]', overrides_json TEXT NOT NULL DEFAULT '{}');
INSERT INTO "tickets" VALUES(1,'example',NULL,'Made before the split','','[]',50,'ready',0,0,0,NULL,NULL,NULL,NULL,NULL,NULL,NULL,'cli:test','2026-01-01T00:00:00.000000Z','2026-01-01T00:00:00.000000Z','[]','{}');
CREATE INDEX tickets_state ON tickets (state, priority);
CREATE INDEX tickets_updated_at ON tickets (updated_at);
CREATE INDEX ticket_events_ticket ON ticket_events (ticket_id, kind);
DELETE FROM "sqlite_sequence";
INSERT INTO "sqlite_sequence" VALUES('tickets',1);
COMMIT;
