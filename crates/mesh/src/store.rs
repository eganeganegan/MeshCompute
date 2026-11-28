use std::{
    fs,
    os::{fd::AsRawFd, unix::fs::OpenOptionsExt},
    path::Path,
    time::Duration,
};

use mesh_protocol::v1::{
    ArtifactCacheInventory, ArtifactResults, AssignedTask, Attempt, Capabilities, Job, JobLogs,
    JobState, ReportRequest, Task, Worker,
};
use prost::Message;
use rusqlite::{
    Connection, OptionalExtension, Row, Transaction, TransactionBehavior, params, types::Type,
};
use tonic::Code;

use crate::resources;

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

const JOB_COLUMNS: &str = "id, state, task, attempt, worker_id, result, submitted_at, reason, reservation, artifact_results";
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
        let version = tx.pragma_query_value(None, "user_version", |row| row.get::<_, u32>(0))?;
        if version == 0 {
            tx.execute_batch(include_str!("schema.sql"))?;
        } else if version > 3 {
            bail!("unsupported Mesh database schema version {version}");
        } else {
            if version < 2 {
                tx.execute_batch(
                    "ALTER TABLE jobs ADD COLUMN reservation BLOB;
                     DROP INDEX one_active_job_per_worker;
                     CREATE INDEX jobs_active_worker ON jobs(worker_id) WHERE state IN (2, 3);
                     PRAGMA user_version = 2;",
                )?;
            }
            if version < 3 {
                tx.execute_batch(
                    "ALTER TABLE jobs ADD COLUMN artifact_results BLOB;
                     PRAGMA user_version = 3;",
                )?;
            }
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
    ) -> Result<Vec<Attempt>> {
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
            cancellations(tx, id)
        })
    }

    pub fn heartbeat(
        &mut self,
        now: i64,
        ttl: i64,
        id: &str,
        session: &[u8],
        cache: Option<ArtifactCacheInventory>,
    ) -> Result<Vec<Attempt>> {
        self.write(now, |tx| {
            let mut caps: Capabilities = tx
                .query_row(
                    "SELECT caps FROM workers WHERE id=?1 AND session=?2 AND expires_at > ?3",
                    params![id, session, now],
                    |row| message(row, 0),
                )
                .optional()?
                .ok_or(Error::Rpc(
                    Code::FailedPrecondition,
                    "worker session is not live",
                ))?;
            if cache.is_some() {
                caps.cache = cache;
            }
            let changed = tx.execute(
                "UPDATE workers SET seen_at=?1, expires_at=?2, caps=?5
                 WHERE id=?3 AND session=?4 AND expires_at > ?1",
                params![now, now + ttl, id, session, caps.encode_to_vec()],
            )?;
            live(changed == 1)?;
            cancellations(tx, id)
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

    pub fn acquire(
        &mut self,
        now: i64,
        id: &str,
        session: &[u8],
        known: Option<&[Attempt]>,
    ) -> Result<Option<AssignedTask>> {
        self.write(now, |tx| {
            require_live(tx, now, id, session)?;
            let active = {
                let mut stmt = tx.prepare_cached(
                    "SELECT id, state, task, attempt, reservation FROM jobs
                     WHERE worker_id=?1 AND state IN (2,3) ORDER BY id",
                )?;
                stmt.query_map([id], assignment)?.collect::<rusqlite::Result<Vec<_>>>()?
            };
            if let Some(missing) = active.iter().find(|job| {
                !known.is_some_and(|known| known.iter().any(|attempt| {
                    attempt.job_id == job.job_id && attempt.attempt == job.attempt
                }))
            }) {
                return Ok(Some(missing.clone()));
            }
            let mut capacity = resources::capacity(tx.query_row(
                "SELECT caps FROM workers WHERE id=?1", [id], |row| message(row, 0)
            )?);
            if known.is_none() { capacity.max_concurrency = 1; }
            if active.len() >= capacity.max_concurrency as usize { return Ok(None); }
            let reservations: Vec<_> = active.into_iter()
                .map(|job| job.reservation.unwrap_or_else(resources::legacy_reservation))
                .collect();
            let candidate = {
                let mut peers = None;
                let mut stmt = tx.prepare_cached(
                    "SELECT j.id, j.task FROM jobs j JOIN workers w ON w.id=?1
                     WHERE j.state=1 AND (j.os IS NULL OR
                        ((j.os='' OR j.os=w.os) AND (j.arch='' OR j.arch=w.arch)))
                     ORDER BY j.id",
                )?;
                let mut rows = stmt.query([id])?;
                let mut candidate = None;
                while let Some(row) = rows.next()? {
                    let task: Task = message(row, 1)?;
                    if known.is_none() && task.resources.is_some() {
                        continue;
                    }
                    let Some(reservation) = resources::reserve(&capacity, &reservations, task.resources.as_ref()) else { continue; };
                    if !task.inputs.is_empty() || !task.outputs.is_empty() {
                        if known.is_none() || !artifact_worker_can_run(tx, id, &task)? {
                            continue;
                        }
                        if !task.inputs.is_empty() {
                            if peers.is_none() {
                                peers = Some(placement_workers(tx, now)?);
                            }
                            let workers = peers.as_deref().unwrap_or_default();
                            let best = workers.iter()
                                .filter(|peer| peer.eligible(&task))
                                .min_by_key(|peer| (peer.estimate(&task), &peer.id));
                            if best.is_some_and(|peer| peer.id != id) {
                                continue;
                            }
                        }
                    }
                    candidate = Some((row.get::<_, i64>(0)?, reservation));
                    break;
                }
                candidate
            };
            let Some((job_id, reservation)) = candidate else { return Ok(None); };
            let task = tx.query_row(
                "UPDATE jobs SET state=?1, worker_id=?2, attempt=attempt+1, reason='', reservation=?4
                 WHERE id=?3 AND state=1 RETURNING id, state, task, attempt, reservation",
                params![RUNNING, id, job_id, reservation.encode_to_vec()], assignment,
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
        let artifacts = ArtifactResults {
            outputs: request.outputs,
            execution_metadata: request.execution_metadata,
            result_manifest: request.result_manifest,
        }
        .encode_to_vec();
        let finished = if summary.exit_code == Some(0) && summary.error.is_empty() {
            JobState::Succeeded
        } else {
            JobState::Failed
        };
        self.write(now, |tx| {
            require_live(tx, now, id, session)?;
            if !artifacts.is_empty() {
                let task = tx.query_row(
                    "SELECT task FROM jobs WHERE id=?1 AND attempt=?2 AND worker_id=?3",
                    params![request.job_id as i64, request.attempt, id],
                    |row| message::<Task>(row, 0),
                ).optional()?.ok_or(Error::Rpc(Code::FailedPrecondition, "assignment is no longer active"))?;
                let collected = ArtifactResults::decode(artifacts.as_slice()).expect("locally encoded results");
                let mut paths = std::collections::HashSet::new();
                if collected.outputs.iter().any(|output| {
                    !paths.insert(&output.path) || !task.outputs.iter().any(|declared| {
                        declared.path == output.path && output.artifact.as_ref().is_some_and(|value| {
                            value.kind == declared.kind || value.kind == mesh_protocol::v1::ArtifactKind::DirectoryManifest as i32
                        })
                    })
                }) {
                    return Err(Error::Rpc(Code::InvalidArgument, "report contains undeclared or duplicate outputs"));
                }
            }
            let change = tx.execute(
                "UPDATE jobs SET state=CASE WHEN state=?1 THEN ?2 ELSE ?3 END, result=?4, logs=?5,
                    artifact_results=?6
                 WHERE id=?7 AND attempt=?8 AND worker_id=?9 AND state IN (2,3)",
                params![
                    CANCELLING,
                    CANCELLED,
                    finished as i32,
                    result,
                    logs,
                    artifacts,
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
                    AND state IN (4,5,6) AND result=?4 AND logs=?5 AND coalesce(artifact_results, X'')=?6)",
                params![
                    request.job_id as i64,
                    request.attempt,
                    id,
                    result,
                    logs,
                    artifacts
                ],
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
            reservation=CASE WHEN state=2 AND attempt < max_attempts THEN NULL ELSE reservation END,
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

fn cancellations(conn: &Connection, id: &str) -> Result<Vec<Attempt>> {
    let mut stmt =
        conn.prepare_cached("SELECT id, attempt FROM jobs WHERE worker_id=?1 AND state=?2")?;
    let rows = stmt.query_map(params![id, CANCELLING], |row| {
        Ok(Attempt {
            job_id: row.get::<_, i64>(0)? as u64,
            attempt: row.get(1)?,
        })
    })?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

struct PlacementWorker {
    id: String,
    caps: Capabilities,
    reservations: Vec<mesh_protocol::v1::Reservation>,
    capacity: mesh_protocol::v1::ResourceCapacity,
    cached: std::collections::HashMap<String, u64>,
    compute_rate: f64,
}

impl PlacementWorker {
    fn eligible(&self, task: &Task) -> bool {
        let Some(cache) = self.caps.cache.as_ref() else {
            return false;
        };
        capacity_fits(cache, task)
            && task.platform.as_ref().is_none_or(|platform| {
                (platform.os.is_empty() || platform.os == self.caps.os)
                    && (platform.arch.is_empty() || platform.arch == self.caps.arch)
            })
            && resources::reserve(&self.capacity, &self.reservations, task.resources.as_ref())
                .is_some()
    }

    fn estimate(&self, task: &Task) -> u64 {
        let cache = self.caps.cache.as_ref().expect("eligible cache");
        let mut missing_bytes = 0u64;
        let mut missing_count = 0u32;
        let mut seen = std::collections::HashSet::new();
        for input in staging_objects(task) {
            if seen.insert(&input.digest) && self.cached.get(&input.digest) != Some(&input.size) {
                missing_bytes = missing_bytes.saturating_add(input.size);
                missing_count += 1;
            }
        }
        // A fixed baseline until workload-specific duration history is available.
        let compute_ms = (1_000.0 * 1_000_000_000.0 / self.compute_rate).ceil() as u64;
        compute_ms.saturating_add(mesh_scheduler::estimate_transfer_ms(
            missing_bytes,
            missing_count,
            cache.bandwidth_bytes_per_second.unwrap_or(32 << 20),
            cache.latency_ms.unwrap_or(5),
            cache.active_transfer_bytes,
        ))
    }
}

fn capacity_fits(cache: &ArtifactCacheInventory, task: &Task) -> bool {
    let mut seen = std::collections::HashSet::new();
    let bytes = staging_objects(task)
        .filter(|artifact| seen.insert(&artifact.digest))
        .fold(0u64, |bytes, artifact| bytes.saturating_add(artifact.size));
    cache
        .capacity_bytes
        .is_none_or(|capacity| bytes <= capacity)
}

fn staging_objects(task: &Task) -> impl Iterator<Item = &mesh_protocol::v1::ArtifactDescriptor> {
    task.staging_objects.iter().chain(
        task.inputs
            .iter()
            .filter_map(|input| input.artifact.as_ref()),
    )
}

fn artifact_worker_can_run(tx: &Transaction<'_>, id: &str, task: &Task) -> Result<bool> {
    let caps: Capabilities = tx.query_row("SELECT caps FROM workers WHERE id=?1", [id], |row| {
        message(row, 0)
    })?;
    Ok(caps
        .cache
        .as_ref()
        .is_some_and(|cache| capacity_fits(cache, task)))
}

fn placement_workers(tx: &Transaction<'_>, now: i64) -> Result<Vec<PlacementWorker>> {
    let mut stmt = tx.prepare_cached("SELECT id, caps FROM workers WHERE expires_at > ?1")?;
    let rows = stmt.query_map([now], |row| {
        Ok((row.get::<_, String>(0)?, message::<Capabilities>(row, 1)?))
    })?;
    let mut reservations =
        tx.prepare_cached("SELECT reservation FROM jobs WHERE worker_id=?1 AND state IN (2,3)")?;
    let mut workers = Vec::new();
    for row in rows {
        let (id, caps) = row?;
        let Some(cache) = caps.cache.as_ref() else {
            continue;
        };
        let active = reservations
            .query_map([&id], |row| {
                Ok(optional_message(row, 0)?.unwrap_or_else(resources::legacy_reservation))
            })?
            .collect::<rusqlite::Result<_>>()?;
        let compute_rate = serde_json::from_slice::<serde_json::Value>(&caps.calibration_json)
            .ok()
            .and_then(|value| value["floating_point_ops_per_second"].as_f64())
            .filter(|rate| *rate > 0.0)
            .unwrap_or(1_000_000_000.0);
        let cached = cache
            .artifacts
            .iter()
            .map(|artifact| (artifact.digest.clone(), artifact.size))
            .collect();
        let capacity = resources::capacity(Capabilities {
            capacity: caps.capacity.clone(),
            cpu_parallelism: caps.cpu_parallelism,
            ..Default::default()
        });
        workers.push(PlacementWorker {
            id,
            caps,
            reservations: active,
            capacity,
            cached,
            compute_rate,
        });
    }
    Ok(workers)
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
    let artifacts: Option<ArtifactResults> = optional_message(row, 9)?;
    let mut task: Task = message(row, 2)?;
    task.staging_objects.clear();
    Ok(Job {
        id: row.get::<_, i64>(0)? as u64,
        state: row.get(1)?,
        task: Some(task),
        attempt: row.get(3)?,
        worker_id: row.get::<_, Option<String>>(4)?.unwrap_or_default(),
        result: optional_message(row, 5)?,
        submitted_at_ms: row.get::<_, i64>(6)? as u64,
        reason: row.get(7)?,
        reservation: optional_message(row, 8)?,
        outputs: artifacts
            .as_ref()
            .map(|value| value.outputs.clone())
            .unwrap_or_default(),
        execution_metadata: artifacts
            .as_ref()
            .and_then(|value| value.execution_metadata.clone()),
        result_manifest: artifacts.and_then(|value| value.result_manifest),
    })
}

fn assignment(row: &Row<'_>) -> rusqlite::Result<AssignedTask> {
    let task: Task = message(row, 2)?;
    Ok(AssignedTask {
        job_id: row.get::<_, i64>(0)? as u64,
        cancel_requested: row.get::<_, i32>(1)? == CANCELLING,
        argv: task.argv,
        attempt: row.get(3)?,
        reservation: optional_message(row, 4)?,
        inputs: task.inputs,
        outputs: task.outputs,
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
            ..Default::default()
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
                    resources: None,
                    ..Default::default()
                },
                None,
            )
            .unwrap();
        let first = store.acquire(12, worker, &old, None).unwrap().unwrap();
        assert_eq!(first.attempt, 1);
        assert_eq!(store.acquire(13, worker, &old, None).unwrap(), Some(first));
        assert!(matches!(
            store.register(14, 10, worker, &new, "", &caps),
            Err(Error::Rpc(Code::Aborted, _))
        ));
        store.register(20, 10, worker, &new, "", &caps).unwrap();
        let second = store.acquire(21, worker, &new, None).unwrap().unwrap();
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
            ..Default::default()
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
            ..Default::default()
        };
        store
            .register(10, 100, "worker", &session, "", &caps)
            .unwrap();
        let task = Task {
            argv: vec!["echo".into()],
            platform: None,
            max_attempts: 1,
            resources: None,
            ..Default::default()
        };
        let job = store.submit(11, task, None).unwrap();
        assert!(
            store
                .acquire(12, "worker", &session, None)
                .unwrap()
                .is_some()
        );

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

    #[test]
    fn acquisition_prefers_cached_inputs_and_does_not_wait_for_expired_workers() {
        use mesh_protocol::v1::{ArtifactDescriptor, ArtifactInput, ArtifactKind};
        let directory = DatabaseDirectory::new();
        let mut store = Store::open(&directory.0.join("test.db")).unwrap();
        let object = ArtifactDescriptor {
            digest: format!("sha256:{}", "a".repeat(64)),
            size: 64 << 20,
            kind: ArtifactKind::Input as i32,
        };
        let caps = |cached, compute_rate| Capabilities {
            os: "linux".into(),
            arch: "aarch64".into(),
            cpu_parallelism: 1,
            calibration_json: serde_json::to_vec(&serde_json::json!({
                "floating_point_ops_per_second": compute_rate,
            }))
            .unwrap(),
            cache: Some(ArtifactCacheInventory {
                capacity_bytes: Some(1 << 30),
                artifacts: if cached {
                    vec![object.clone()]
                } else {
                    Vec::new()
                },
                bandwidth_bytes_per_second: Some(1 << 20),
                latency_ms: Some(40),
                ..Default::default()
            }),
            ..Default::default()
        };
        let session = [3; 16];
        store
            .register(1, 100, "fast", &session, "", &caps(false, 2_000_000_000u64))
            .unwrap();
        store
            .register(1, 10, "cached", &session, "", &caps(true, 500_000_000u64))
            .unwrap();
        let task = Task {
            argv: vec!["echo".into()],
            max_attempts: 1,
            inputs: vec![ArtifactInput {
                artifact: Some(object.clone()),
                path: "data.bin".into(),
                executable: false,
            }],
            ..Default::default()
        };
        let first = store.submit(2, task.clone(), None).unwrap().id;
        assert!(
            store
                .acquire(3, "fast", &session, Some(&[]))
                .unwrap()
                .is_none()
        );
        assert_eq!(
            store
                .acquire(4, "cached", &session, Some(&[]))
                .unwrap()
                .unwrap()
                .job_id,
            first
        );
        let second = store.submit(5, task, None).unwrap().id;
        assert_eq!(
            store
                .acquire(12, "fast", &session, Some(&[]))
                .unwrap()
                .unwrap()
                .job_id,
            second
        );
    }

    #[test]
    fn migrates_v1_and_restores_reservations_after_restart() {
        use mesh_protocol::v1::{ResourceCapacity, ResourceRequest};
        let directory = DatabaseDirectory::new();
        let path = directory.0.join("test.db");
        let previous = Connection::open(&path).unwrap();
        previous.execute_batch(include_str!("schema.sql")).unwrap();
        previous
            .execute_batch(
                "ALTER TABLE jobs DROP COLUMN artifact_results;
             ALTER TABLE jobs DROP COLUMN reservation;
             DROP INDEX jobs_active_worker;
             CREATE UNIQUE INDEX one_active_job_per_worker ON jobs(worker_id) WHERE state IN (2, 3);
             PRAGMA user_version = 1;",
            )
            .unwrap();
        let legacy_task = Task {
            argv: vec!["echo".into()],
            max_attempts: 1,
            ..Default::default()
        };
        previous
            .execute(
                "INSERT INTO jobs(task,max_attempts,state,submitted_at) VALUES (?1,1,1,9)",
                [legacy_task.encode_to_vec()],
            )
            .unwrap();
        drop(previous);

        let mut store = Store::open(&path).unwrap();
        assert_eq!(store.get(10, 1).unwrap().task, Some(legacy_task));
        let session = [7; 16];
        let caps = Capabilities {
            os: "linux".into(),
            arch: "aarch64".into(),
            cpu_parallelism: 4,
            system_memory_bytes: Some(16),
            capacity: Some(ResourceCapacity {
                cpu_slots: 4,
                max_concurrency: 3,
                memory_bytes: Some(16),
                ..Default::default()
            }),
            ..Default::default()
        };
        store
            .register(10, 100, "test", &session, "", &caps)
            .unwrap();
        let task = Task {
            argv: vec!["echo".into()],
            platform: Some(Platform {
                os: String::new(),
                arch: "aarch64".into(),
            }),
            max_attempts: 1,
            resources: Some(ResourceRequest {
                cpus: 2,
                memory_bytes: 8,
                ..Default::default()
            }),
            ..Default::default()
        };
        let large = store.submit(11, task.clone(), None).unwrap().id;
        let waiting = store.submit(11, task, None).unwrap().id;
        let first = store
            .acquire(12, "test", &session, Some(&[]))
            .unwrap()
            .unwrap();
        assert_eq!(first.job_id, 1);
        let mut known = vec![Attempt {
            job_id: first.job_id,
            attempt: first.attempt,
        }];

        let second = store
            .acquire(13, "test", &session, Some(&known))
            .unwrap()
            .unwrap();
        assert_eq!(second.job_id, large);
        assert_eq!(second.reservation.as_ref().unwrap().host_memory_bytes, 8);
        // A response lost between controller and worker is replayed intact.
        assert_eq!(
            store.acquire(14, "test", &session, Some(&known)).unwrap(),
            Some(second.clone())
        );
        known.push(Attempt {
            job_id: large,
            attempt: second.attempt,
        });

        drop(store);
        let mut store = Store::open(&path).unwrap();
        assert_eq!(
            store.get(15, large as i64).unwrap().reservation,
            second.reservation
        );
        assert!(
            store
                .acquire(15, "test", &session, Some(&known))
                .unwrap()
                .is_none()
        );
        store.cancel(16, large as i64).unwrap();
        assert_eq!(
            store.heartbeat(17, 100, "test", &session, None).unwrap(),
            std::slice::from_ref(&known[1])
        );
        store
            .report(
                18,
                "test",
                &session,
                ReportRequest {
                    job_id: large,
                    attempt: second.attempt,
                    credentials: None,
                    result: Some(ResultSummary {
                        exit_code: Some(0),
                        ..Default::default()
                    }),
                    logs: Some(JobLogs::default()),
                    ..Default::default()
                },
            )
            .unwrap();
        assert_eq!(
            store
                .acquire(19, "test", &session, Some(&known))
                .unwrap()
                .unwrap()
                .job_id,
            waiting
        );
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
