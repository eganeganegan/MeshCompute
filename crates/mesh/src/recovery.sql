ALTER TABLE workers ADD COLUMN mode INTEGER NOT NULL DEFAULT 1 CHECK(mode BETWEEN 1 AND 3);
ALTER TABLE workers ADD COLUMN local_drain INTEGER NOT NULL DEFAULT 0 CHECK(local_drain IN (0,1));
ALTER TABLE workers ADD COLUMN recovery INTEGER NOT NULL DEFAULT 0 CHECK(recovery IN (0,1));
ALTER TABLE jobs ADD COLUMN execution_id BLOB CHECK(execution_id IS NULL OR length(execution_id)=16);
ALTER TABLE jobs ADD COLUMN lease_until INTEGER;
ALTER TABLE jobs ADD COLUMN retry_at INTEGER NOT NULL DEFAULT 0 CHECK(retry_at >= 0);
ALTER TABLE jobs ADD COLUMN failure INTEGER NOT NULL DEFAULT 0 CHECK(failure BETWEEN 0 AND 7);

CREATE TABLE report_receipts (
    job_id INTEGER NOT NULL REFERENCES jobs(id),
    attempt INTEGER NOT NULL CHECK(attempt BETWEEN 1 AND 5),
    worker_id TEXT NOT NULL REFERENCES workers(id),
    session BLOB NOT NULL CHECK(length(session)=16),
    fingerprint BLOB NOT NULL CHECK(length(fingerprint)=32),
    PRIMARY KEY(job_id, attempt)
) STRICT;

CREATE TABLE checkpoints (
    job_id INTEGER NOT NULL REFERENCES jobs(id),
    attempt INTEGER NOT NULL CHECK(attempt BETWEEN 1 AND 5),
    sequence INTEGER NOT NULL CHECK(sequence > 0),
    artifact BLOB NOT NULL,
    os TEXT NOT NULL,
    arch TEXT NOT NULL,
    backend TEXT NOT NULL,
    published_at INTEGER NOT NULL,
    PRIMARY KEY(job_id, attempt, sequence)
) STRICT;

CREATE UNIQUE INDEX job_execution_ids ON jobs(execution_id) WHERE execution_id IS NOT NULL;
PRAGMA user_version = 4;
