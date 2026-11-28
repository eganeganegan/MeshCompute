use std::{
    fs,
    os::{fd::AsRawFd, unix::fs::OpenOptionsExt},
    path::Path,
    time::Duration,
};

use mesh_protocol::v1::{
    AssignedTask, Capabilities, Job, JobLogs, JobState, ReportRequest, Task, Worker,
};
use prost::Message;
use rusqlite::{
    Connection, OptionalExtension, Row, Transaction, TransactionBehavior, params, types::Type,
};
use tonic::Code;

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug)]
pub enum Error {
    Rpc(Code, &'static str),
    Sql(rusqlite::Error),
}

impl From<rusqlite::Error> for Error {
    fn from(error: rusqlite::Error) -> Self {
        Self::Sql(error)
    }
}

const JOB_COLUMNS: &str = "id, state, task, attempt, worker_id, result, submitted_at, reason";
const QUEUED: i32 = JobState::Queued as i32;
const RUNNING: i32 = JobState::Running as i32;
const CANCELLING: i32 = JobState::Cancelling as i32;
const CANCELLED: i32 = JobState::Cancelled as i32;

pub struct Store {
    conn: Connection,
    _lock: fs::File,
}

impl Store {
    pub fn open(path: &Path) -> anyhow::Result<Self> {
        use anyhow::{Context, bail};

        let mut lock_path = path.as_os_str().to_owned();
        lock_path.push(".lock");
        let lock = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .open(&lock_path)
            .with_context(|| format!("opening controller lock for {}", path.display()))?;
        // SAFETY: lock owns a valid file descriptor and outlives the SQLite connection.
        if unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
            bail!(
                "locking {}: {}",
                path.display(),
                std::io::Error::last_os_error()
            );
        }

        fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .open(path)?;
        let mut conn = Connection::open(path)?;
        conn.busy_timeout(Duration::from_secs(2))?;
        conn.execute_batch(
            "PRAGMA foreign_keys = ON; PRAGMA journal_mode = WAL; PRAGMA synchronous = FULL;",
        )?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        match tx.pragma_query_value(None, "user_version", |row| row.get::<_, u32>(0))? {
            0 => tx.execute_batch(include_str!("schema.sql"))?,
            1 => (),
            version => bail!("unsupported Mesh database schema version {version}"),
        }
        tx.commit()?;
        Ok(Self { conn, _lock: lock })
    }

    fn write<T>(&mut self, now: i64, f: impl FnOnce(&Transaction<'_>) -> Result<T>) -> Result<T> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        expire(&tx, now)?;
        let value = f(&tx)?;
        tx.commit()?;
        Ok(value)
    }

    pub fn maintain(&mut self, now: i64) -> Result<()> {
        self.write(now, |_| Ok(()))
    }

    pub fn register(
        &mut self,
        now: i64,
        ttl: i64,
        id: &str,
        session: &[u8],
        name: &str,
        caps: &Capabilities,
    ) -> Result<bool> {
        self.write(now, |tx| {
            let changed = tx.execute(
                "INSERT INTO workers(id, session, name, caps, os, arch, seen_at, expires_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
                 ON CONFLICT(id) DO UPDATE SET session=excluded.session, name=excluded.name,
                    caps=excluded.caps, os=excluded.os, arch=excluded.arch,
                    seen_at=excluded.seen_at, expires_at=excluded.expires_at
                 WHERE workers.session=excluded.session OR workers.expires_at <= excluded.seen_at",
                params![
                    id,
                    session,
                    name,
                    caps.encode_to_vec(),
                    caps.os,
                    caps.arch,
                    now,
                    now + ttl
                ],
            )?;
            if changed == 0 {
                return Err(Error::Rpc(
                    Code::Aborted,
                    "worker identity already has a live session",
                ));
            }
            cancel_requested(tx, id)
        })
    }

    pub fn heartbeat(&mut self, now: i64, ttl: i64, id: &str, session: &[u8]) -> Result<bool> {
        self.write(now, |tx| {
            let changed = tx.execute(
                "UPDATE workers SET seen_at=?1, expires_at=?2
                 WHERE id=?3 AND session=?4 AND expires_at > ?1",
                params![now, now + ttl, id, session],
            )?;
            live(changed == 1)?;
            cancel_requested(tx, id)
        })
    }

    pub fn disconnect(&mut self, now: i64, id: &str, session: &[u8]) -> Result<()> {
        self.write(now, |tx| {
            tx.execute(
                "UPDATE workers SET expires_at=?1 WHERE id=?2 AND session=?3 AND expires_at > ?1",
                params![now, id, session],
            )?;
            expire(tx, now)?;
            Ok(())
        })
    }

    pub fn submit(&mut self, now: i64, task: Task, request_id: Option<Vec<u8>>) -> Result<Job> {
        let encoded = task.encode_to_vec();
        let platform = task.platform.as_ref();
        self.write(now, |tx| {
            if let Some(key) = request_id.as_ref() {
                let existing = tx
                    .query_row(
                        "SELECT id, task FROM jobs WHERE request_id=?1",
                        [key],
                        |row| Ok((row.get::<_, i64>(0)?, row.get::<_, Vec<u8>>(1)?)),
                    )
                    .optional()?;
                if let Some((id, previous)) = existing {
                    if previous != encoded {
                        return Err(Error::Rpc(
                            Code::AlreadyExists,
                            "submission ID already has a different task",
                        ));
                    }
                    return read_job(tx, id);
                }
            }
            tx.execute(
                "INSERT INTO jobs(request_id, task, os, arch, max_attempts, state, submitted_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                params![
                    request_id,
                    encoded,
                    platform.map(|p| p.os.as_str()),
                    platform.map(|p| p.arch.as_str()),
                    task.max_attempts,
                    QUEUED,
                    now
                ],
            )?;
            read_job(tx, tx.last_insert_rowid())
        })
    }

    pub fn acquire(&mut self, now: i64, id: &str, session: &[u8]) -> Result<Option<AssignedTask>> {
        self.write(now, |tx| {
            require_live(tx, now, id, session)?;
            let active = tx.query_row(
                "SELECT id, state, task, attempt FROM jobs WHERE worker_id=?1 AND state IN (2,3)",
                [id], assignment,
            ).optional()?;
            if active.is_some() {
                return Ok(active);
            }
            let candidate = tx
                .query_row(
                    "SELECT j.id FROM jobs j JOIN workers w ON w.id=?1
                 WHERE j.state=1 AND (j.os IS NULL OR (j.os=w.os AND j.arch=w.arch))
                 ORDER BY j.id LIMIT 1",
                    [id],
                    |row| row.get::<_, i64>(0),
                )
                .optional()?;
            let Some(job_id) = candidate else {
                return Ok(None);
            };
            let task = tx.query_row(
                "UPDATE jobs SET state=?1, worker_id=?2, attempt=attempt+1, reason=''
                 WHERE id=?3 AND state=1 RETURNING id, state, task, attempt",
                params![RUNNING, id, job_id],
                assignment,
            )?;
            Ok(Some(task))
        })
    }

    pub fn report(
        &mut self,
        now: i64,
        id: &str,
        session: &[u8],
        request: ReportRequest,
    ) -> Result<()> {
        let summary = request.result.as_ref().expect("validated report summary");
        let result = summary.encode_to_vec();
        let logs = request.logs.expect("validated report logs").encode_to_vec();
        let finished = if summary.exit_code == Some(0) && summary.error.is_empty() {
            JobState::Succeeded
        } else {
            JobState::Failed
        };
        self.write(now, |tx| {
            require_live(tx, now, id, session)?;
            let change = tx.execute(
                "UPDATE jobs SET state=CASE WHEN state=?1 THEN ?2 ELSE ?3 END, result=?4, logs=?5
                 WHERE id=?6 AND attempt=?7 AND worker_id=?8 AND state IN (2,3)",
                params![
                    CANCELLING,
                    CANCELLED,
                    finished as i32,
                    result,
                    logs,
                    request.job_id as i64,
                    request.attempt,
                    id
                ],
            )?;
            if change == 1 {
                return Ok(());
            }
            let duplicate: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM jobs WHERE id=?1 AND attempt=?2 AND worker_id=?3
                    AND state IN (4,5,6) AND result=?4 AND logs=?5)",
                params![request.job_id as i64, request.attempt, id, result, logs],
                |row| row.get(0),
            )?;
            if duplicate {
                return Ok(());
            }
            Err(Error::Rpc(
                Code::FailedPrecondition,
                "assignment is no longer active",
            ))
        })
    }

    pub fn cancel(&mut self, now: i64, id: i64) -> Result<Job> {
        self.write(now, |tx| {
            tx.execute(
                "UPDATE jobs SET state=CASE WHEN state=?1 THEN ?2 ELSE ?3 END,
                    reason='cancel requested'
                 WHERE id=?4 AND state IN (1,2)",
                params![QUEUED, CANCELLED, CANCELLING, id],
            )?;
            read_job(tx, id)
        })
    }

    pub fn get(&mut self, now: i64, id: i64) -> Result<Job> {
        self.write(now, |tx| read_job(tx, id))
    }

    pub fn logs(&mut self, now: i64, id: i64) -> Result<JobLogs> {
        self.write(now, |tx| {
            tx.query_row("SELECT logs FROM jobs WHERE id=?1", [id], |row| {
                optional_message(row, 0)
            })
            .optional()?
            .ok_or(Error::Rpc(Code::NotFound, "unknown job"))?
            .ok_or(Error::Rpc(
                Code::FailedPrecondition,
                "job has no reported logs",
            ))
        })
    }

    pub fn jobs(&mut self, now: i64, limit: u32, before: i64) -> Result<Vec<Job>> {
        self.write(now, |tx| {
            let mut stmt = tx.prepare(&format!(
                "SELECT {JOB_COLUMNS} FROM jobs WHERE (?1=0 OR id < ?1) ORDER BY id DESC LIMIT ?2"
            ))?;
            Ok(stmt
                .query_map(params![before, limit], job)?
                .collect::<rusqlite::Result<_>>()?)
        })
    }

    pub fn workers(&self, now: i64, limit: u32, after_id: &str) -> Result<Vec<Worker>> {
        let mut stmt = self.conn.prepare(
            "SELECT id, name, caps, expires_at > ?1, seen_at FROM workers
             WHERE id > ?2 ORDER BY id LIMIT ?3",
        )?;
        Ok(stmt
            .query_map(params![now, after_id, limit], |row| {
                Ok(Worker {
                    id: row.get(0)?,
                    name: row.get(1)?,
                    capabilities: Some(message(row, 2)?),
                    online: row.get(3)?,
                    last_seen_at_ms: row.get::<_, i64>(4)? as u64,
                })
            })?
            .collect::<rusqlite::Result<_>>()?)
    }
}

fn expire(conn: &Connection, now: i64) -> rusqlite::Result<()> {
    conn.execute(
        "UPDATE jobs SET
            state=CASE WHEN state=3 THEN 6 WHEN attempt < max_attempts THEN 1 ELSE 7 END,
            worker_id=CASE WHEN state=2 AND attempt < max_attempts THEN NULL ELSE worker_id END,
            reason=CASE WHEN state=3 THEN 'worker lease ended during cancellation'
                        WHEN attempt < max_attempts THEN 'retrying after worker lease ended'
                        ELSE 'worker lease ended before reporting a result' END
         WHERE state IN (2,3) AND worker_id IN (SELECT id FROM workers WHERE expires_at <= ?1)",
        [now],
    )?;
    Ok(())
}

fn require_live(conn: &Connection, now: i64, id: &str, session: &[u8]) -> Result<()> {
    let valid = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM workers WHERE id=?1 AND session=?2 AND expires_at > ?3)",
        params![id, session, now],
        |row| row.get(0),
    )?;
    live(valid)
}

fn live(valid: bool) -> Result<()> {
    if !valid {
        return Err(Error::Rpc(
            Code::FailedPrecondition,
            "worker session is not active",
        ));
    }
    Ok(())
}

fn cancel_requested(conn: &Connection, id: &str) -> Result<bool> {
    Ok(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM jobs WHERE worker_id=?1 AND state=?2)",
        params![id, CANCELLING],
        |row| row.get(0),
    )?)
}

fn read_job(conn: &Connection, id: i64) -> Result<Job> {
    conn.query_row(
        &format!("SELECT {JOB_COLUMNS} FROM jobs WHERE id=?1"),
        [id],
        job,
    )
    .optional()?
    .ok_or(Error::Rpc(Code::NotFound, "unknown job"))
}

fn job(row: &Row<'_>) -> rusqlite::Result<Job> {
    Ok(Job {
        id: row.get::<_, i64>(0)? as u64,
        state: row.get(1)?,
        task: Some(message(row, 2)?),
        attempt: row.get(3)?,
        worker_id: row.get::<_, Option<String>>(4)?.unwrap_or_default(),
        result: optional_message(row, 5)?,
        submitted_at_ms: row.get::<_, i64>(6)? as u64,
        reason: row.get(7)?,
    })
}

fn assignment(row: &Row<'_>) -> rusqlite::Result<AssignedTask> {
    let task: Task = message(row, 2)?;
    Ok(AssignedTask {
        job_id: row.get::<_, i64>(0)? as u64,
        cancel_requested: row.get::<_, i32>(1)? == CANCELLING,
        argv: task.argv,
        attempt: row.get(3)?,
    })
}

fn message<T: Message + Default>(row: &Row<'_>, index: usize) -> rusqlite::Result<T> {
    let bytes: Vec<u8> = row.get(index)?;
    decode(&bytes, index)
}

fn optional_message<T: Message + Default>(
    row: &Row<'_>,
    index: usize,
) -> rusqlite::Result<Option<T>> {
    row.get::<_, Option<Vec<u8>>>(index)?
        .map(|bytes| decode(&bytes, index))
        .transpose()
}

fn decode<T: Message + Default>(bytes: &[u8], index: usize) -> rusqlite::Result<T> {
    T::decode(bytes).map_err(|error| {
        rusqlite::Error::FromSqlConversionFailure(index, Type::Blob, Box::new(error))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use mesh_protocol::v1::{Platform, ResultSummary};

    #[test]
    fn lease_expiry_and_session_changes_fence_stale_reports() {
        let directory = DatabaseDirectory::new();
        let mut store = Store::open(&directory.0.join("test.db")).unwrap();
        let worker = "worker";
        let old = [1; 16];
        let new = [2; 16];
        let caps = Capabilities {
            os: "linux".into(),
            arch: "aarch64".into(),
            cpu_parallelism: 2,
            system_memory_bytes: None,
        };
        store.register(10, 10, worker, &old, "", &caps).unwrap();
        let job = store
            .submit(
                11,
                Task {
                    argv: vec!["echo".into()],
                    platform: Some(Platform {
                        os: "linux".into(),
                        arch: "aarch64".into(),
                    }),
                    max_attempts: 2,
                },
                None,
            )
            .unwrap();
        let first = store.acquire(12, worker, &old).unwrap().unwrap();
        assert_eq!(first.attempt, 1);
        assert_eq!(store.acquire(13, worker, &old).unwrap(), Some(first));
        assert!(matches!(
            store.register(14, 10, worker, &new, "", &caps),
            Err(Error::Rpc(Code::Aborted, _))
        ));
        store.register(20, 10, worker, &new, "", &caps).unwrap();
        let second = store.acquire(21, worker, &new).unwrap().unwrap();
        assert_eq!(second.attempt, 2);
        let mut report = ReportRequest {
            credentials: None,
            job_id: job.id,
            attempt: 1,
            result: Some(ResultSummary {
                exit_code: Some(0),
                ..Default::default()
            }),
            logs: Some(JobLogs::default()),
        };
        assert!(matches!(
            store.report(22, worker, &old, report.clone()),
            Err(Error::Rpc(Code::FailedPrecondition, _))
        ));
        assert!(matches!(
            store.report(22, worker, &new, report.clone()),
            Err(Error::Rpc(Code::FailedPrecondition, _))
        ));
        report.attempt = 2;
        store.report(23, worker, &new, report.clone()).unwrap();
        store.report(24, worker, &new, report).unwrap();
        assert_eq!(
            store.cancel(25, job.id as i64).unwrap().state,
            JobState::Succeeded as i32
        );
    }

    #[test]
    fn disconnect_expires_the_session_and_its_active_assignment() {
        let directory = DatabaseDirectory::new();
        let mut store = Store::open(&directory.0.join("test.db")).unwrap();
        let session = [1; 16];
        let caps = Capabilities {
            os: "linux".into(),
            arch: "aarch64".into(),
            cpu_parallelism: 2,
            system_memory_bytes: None,
        };
        store
            .register(10, 100, "worker", &session, "", &caps)
            .unwrap();
        let task = Task {
            argv: vec!["echo".into()],
            platform: None,
            max_attempts: 1,
        };
        let job = store.submit(11, task, None).unwrap();
        assert!(store.acquire(12, "worker", &session).unwrap().is_some());

        store.disconnect(13, "worker", &session).unwrap();

        assert!(!store.workers(13, 1, "").unwrap()[0].online);
        let state = read_job(&store.conn, job.id as i64).unwrap().state;
        assert_eq!(state, JobState::Lost as i32);
    }

    #[test]
    fn a_second_controller_cannot_open_the_same_database() {
        let directory = DatabaseDirectory::new();
        let path = directory.0.join("test.db");
        let first = Store::open(&path).unwrap();
        assert!(Store::open(&path).is_err());
        drop(first);
        Store::open(&path).unwrap();
    }

    struct DatabaseDirectory(std::path::PathBuf);

    impl DatabaseDirectory {
        fn new() -> Self {
            let suffix = crate::random::<12>().unwrap();
            let path = std::env::temp_dir().join(format!("mesh-store-{}", hex::encode(suffix)));
            fs::create_dir(&path).unwrap();
            Self(path)
        }
    }

    impl Drop for DatabaseDirectory {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
}
