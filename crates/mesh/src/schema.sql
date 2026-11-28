CREATE TABLE workers (
    id TEXT PRIMARY KEY,
    session BLOB NOT NULL CHECK(length(session) = 16),
    name TEXT NOT NULL,
    caps BLOB NOT NULL,
    os TEXT NOT NULL,
    arch TEXT NOT NULL,
    seen_at INTEGER NOT NULL,
    expires_at INTEGER NOT NULL
) STRICT;

CREATE TABLE jobs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    request_id BLOB UNIQUE CHECK(request_id IS NULL OR length(request_id) = 16),
    task BLOB NOT NULL,
    os TEXT,
    arch TEXT,
    max_attempts INTEGER NOT NULL CHECK(max_attempts BETWEEN 1 AND 5),
    state INTEGER NOT NULL CHECK(state BETWEEN 1 AND 7),
    attempt INTEGER NOT NULL DEFAULT 0 CHECK(attempt BETWEEN 0 AND max_attempts),
    worker_id TEXT REFERENCES workers(id),
    submitted_at INTEGER NOT NULL,
    result BLOB,
    logs BLOB,
    reservation BLOB,
    artifact_results BLOB,
    reason TEXT NOT NULL DEFAULT '',
    CHECK ((os IS NULL) = (arch IS NULL)),
    CHECK (state NOT IN (2, 3) OR (worker_id IS NOT NULL AND attempt > 0)),
    CHECK (state <> 1 OR worker_id IS NULL),
    CHECK ((result IS NULL) = (logs IS NULL))
) STRICT;

CREATE INDEX jobs_ready ON jobs(id) WHERE state = 1;
CREATE INDEX jobs_active_worker ON jobs(worker_id) WHERE state IN (2, 3);
PRAGMA user_version = 3;
