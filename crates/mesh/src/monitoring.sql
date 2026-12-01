ALTER TABLE jobs ADD COLUMN logs_expired INTEGER NOT NULL DEFAULT 0 CHECK(logs_expired IN (0,1));
CREATE TABLE monitor_settings (
    singleton INTEGER PRIMARY KEY CHECK(singleton=1),
    max_events INTEGER NOT NULL DEFAULT 4096,
    log_jobs INTEGER NOT NULL DEFAULT 256,
    retention_ms INTEGER NOT NULL DEFAULT 86400000,
    clock_ms INTEGER NOT NULL DEFAULT 0
) STRICT;
INSERT INTO monitor_settings(singleton) VALUES(1);
CREATE TABLE monitor_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    at_ms INTEGER NOT NULL,
    kind TEXT NOT NULL,
    job_id INTEGER,
    attempt INTEGER,
    execution_id TEXT,
    worker_id TEXT,
    state INTEGER,
    reason TEXT NOT NULL,
    duration_ms INTEGER,
    failure INTEGER,
    exit_code INTEGER,
    signal INTEGER,
    error TEXT
) STRICT;
CREATE INDEX monitor_events_task ON monitor_events(job_id,id);
CREATE INDEX monitor_events_age ON monitor_events(at_ms);
CREATE INDEX monitor_active_jobs ON jobs(id) WHERE state IN (1,2,3);
CREATE TABLE monitor_job_counts(state INTEGER PRIMARY KEY, count INTEGER NOT NULL) STRICT;
INSERT INTO monitor_job_counts SELECT state,count(*) FROM jobs GROUP BY state;
CREATE TRIGGER monitor_count_insert AFTER INSERT ON jobs BEGIN
    INSERT INTO monitor_job_counts VALUES(NEW.state,1) ON CONFLICT(state) DO UPDATE SET count=count+1;
END;
CREATE TRIGGER monitor_count_update AFTER UPDATE OF state ON jobs WHEN NEW.state<>OLD.state BEGIN
    UPDATE monitor_job_counts SET count=count-1 WHERE state=OLD.state;
    INSERT INTO monitor_job_counts VALUES(NEW.state,1) ON CONFLICT(state) DO UPDATE SET count=count+1;
END;
CREATE TABLE monitor_log_times(job_id INTEGER PRIMARY KEY REFERENCES jobs(id), at_ms INTEGER NOT NULL) STRICT;
INSERT INTO monitor_log_times SELECT id,submitted_at FROM jobs WHERE logs IS NOT NULL;
CREATE TABLE monitor_live_logs (
    job_id INTEGER PRIMARY KEY REFERENCES jobs(id),
    attempt INTEGER NOT NULL,
    execution_id BLOB NOT NULL,
    logs BLOB NOT NULL,
    at_ms INTEGER NOT NULL
) STRICT;
CREATE TRIGGER monitor_live_bound AFTER INSERT ON monitor_live_logs BEGIN
    DELETE FROM monitor_live_logs WHERE job_id NOT IN (SELECT job_id FROM monitor_live_logs ORDER BY at_ms DESC,job_id DESC LIMIT (SELECT log_jobs FROM monitor_settings));
END;
CREATE TRIGGER monitor_submitted AFTER INSERT ON jobs BEGIN
    INSERT INTO monitor_events(at_ms,kind,job_id,attempt,state,reason)
    VALUES(NEW.submitted_at,'submitted',NEW.id,0,NEW.state,'accepted');
END;
CREATE TRIGGER monitor_transition AFTER UPDATE OF state,attempt ON jobs
WHEN NEW.state<>OLD.state OR NEW.attempt<>OLD.attempt BEGIN
    INSERT INTO monitor_events(at_ms,kind,job_id,attempt,execution_id,worker_id,state,reason)
    VALUES((SELECT clock_ms FROM monitor_settings),'transition',NEW.id,NEW.attempt,
        lower(hex(coalesce(NEW.execution_id,OLD.execution_id))),coalesce(NEW.worker_id,OLD.worker_id),NEW.state,substr(NEW.reason,1,8192));
    DELETE FROM monitor_live_logs WHERE job_id=NEW.id;
END;
CREATE TRIGGER monitor_worker_mode AFTER UPDATE OF mode ON workers WHEN NEW.mode<>OLD.mode BEGIN
    INSERT INTO monitor_events(at_ms,kind,worker_id,state,reason)
    VALUES((SELECT clock_ms FROM monitor_settings),'worker-mode',NEW.id,NEW.mode,'operator changed worker mode');
END;
CREATE TRIGGER monitor_event_bound AFTER INSERT ON monitor_events BEGIN
    DELETE FROM monitor_events WHERE id <= NEW.id-(SELECT max_events FROM monitor_settings);
END;
CREATE TRIGGER monitor_log_time AFTER UPDATE OF logs ON jobs WHEN NEW.logs IS NOT NULL AND NEW.logs_expired=0 BEGIN
    INSERT OR REPLACE INTO monitor_log_times VALUES(NEW.id,(SELECT clock_ms FROM monitor_settings));
END;
PRAGMA user_version = 5;
