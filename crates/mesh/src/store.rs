use std::{
    fs,
    os::{fd::AsRawFd, unix::fs::OpenOptionsExt},
    path::Path,
    time::Duration,
};

use mesh_protocol::v1::{
    ArtifactCacheInventory, ArtifactDescriptor, ArtifactResults, AssignedTask, Attempt,
    Capabilities, Checkpoint, FailureClass, Job, JobLogs, JobState, PublishCheckpointRequest,
    ReportRequest, ResultSummary, Task, Worker, WorkerMode,
};
use prost::Message;
use rusqlite::{
    Connection, OptionalExtension, Row, Transaction, TransactionBehavior, params, types::Type,
};
use sha2::{Digest, Sha256};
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

const JOB_COLUMNS: &str = "id, state, task, attempt, worker_id, result, submitted_at, reason, reservation, artifact_results, execution_id, retry_at, failure,
    (SELECT artifact FROM checkpoints WHERE job_id=jobs.id ORDER BY attempt DESC, sequence DESC LIMIT 1),
    (SELECT attempt FROM checkpoints WHERE job_id=jobs.id ORDER BY attempt DESC, sequence DESC LIMIT 1),
    (SELECT sequence FROM checkpoints WHERE job_id=jobs.id ORDER BY attempt DESC, sequence DESC LIMIT 1),
    (SELECT published_at FROM checkpoints WHERE job_id=jobs.id ORDER BY attempt DESC, sequence DESC LIMIT 1)";
const QUEUED: i32 = JobState::Queued as i32;
const RUNNING: i32 = JobState::Running as i32;
const CANCELLING: i32 = JobState::Cancelling as i32;
const CANCELLED: i32 = JobState::Cancelled as i32;

pub struct LeaseState {
    pub active: Vec<Attempt>,
    pub cancellations: Vec<Attempt>,
    pub draining: bool,
    pub recovery: bool,
}

pub struct Store {
    conn: Connection,
    _lock: fs::File,
    energy: Option<mesh_scheduler::EnergyScheduler>,
}

mod monitoring;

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
        } else if version > 5 {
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
        if version < 4 {
            tx.execute_batch(include_str!("recovery.sql"))?;
        }
        if version < 5 {
            tx.execute_batch(include_str!("monitoring.sql"))?;
        }
        validate_recovery(&tx).context("validating persisted controller state")?;
        tx.commit()?;
        Ok(Self {
            conn,
            _lock: lock,
            energy: None,
        })
    }

    pub fn configure_energy(
        &mut self,
        config: mesh_scheduler::EnergyConfig,
    ) -> std::result::Result<(), String> {
        self.energy = Some(mesh_scheduler::EnergyScheduler::new(config)?);
        Ok(())
    }

    fn write_with_energy<T>(
        &mut self,
        now: i64,
        f: impl FnOnce(&Transaction<'_>, &mut Option<mesh_scheduler::EnergyScheduler>) -> Result<T>,
    ) -> Result<T> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        monitoring::clock(&tx, now)?;
        expire(&tx, now)?;
        let value = f(&tx, &mut self.energy)?;
        tx.commit()?;
        Ok(value)
    }

    fn write<T>(&mut self, now: i64, f: impl FnOnce(&Transaction<'_>) -> Result<T>) -> Result<T> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        monitoring::clock(&tx, now)?;
        expire(&tx, now)?;
        let value = f(&tx)?;
        tx.commit()?;
        Ok(value)
    }

    pub fn maintain(&mut self, now: i64) -> Result<()> {
        self.write(now, |tx| monitoring::prune(tx, now))
    }

    #[allow(clippy::too_many_arguments)]
    pub fn register(
        &mut self,
        now: i64,
        ttl: i64,
        id: &str,
        session: &[u8],
        name: &str,
        caps: &Capabilities,
        recovery: bool,
    ) -> Result<LeaseState> {
        let state=self.write(now, |tx| {
            let changed = tx.execute(
                "INSERT INTO workers(id, session, name, caps, os, arch, seen_at, expires_at, recovery)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
                 ON CONFLICT(id) DO UPDATE SET session=excluded.session, name=excluded.name,
                    caps=excluded.caps, os=excluded.os, arch=excluded.arch,
                    seen_at=excluded.seen_at, expires_at=excluded.expires_at, recovery=excluded.recovery,
                    local_drain=CASE WHEN workers.session=excluded.session THEN workers.local_drain ELSE 0 END
                 WHERE workers.mode<>3 AND (workers.expires_at <= excluded.seen_at OR
                    (workers.session=excluded.session AND workers.recovery=excluded.recovery))",
                params![
                    id,
                    session,
                    name,
                    caps.encode_to_vec(),
                    caps.os,
                    caps.arch,
                    now,
                    now + ttl,
                    recovery
                ],
            )?;
            if changed == 0 {
                if tx.query_row("SELECT mode=3 FROM workers WHERE id=?1", [id], |row| row.get(0))? {
                    return Err(Error::Rpc(Code::PermissionDenied, "worker was removed"));
                }
                return Err(Error::Rpc(
                    Code::Aborted,
                    "worker identity already has a live session",
                ));
            }
            lease_state(tx, id)
        })?;
        if let Some(scheduler) = &mut self.energy {
            scheduler.forget_worker(id);
        }
        Ok(state)
    }

    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub fn heartbeat(
        &mut self,
        now: i64,
        ttl: i64,
        id: &str,
        session: &[u8],
        cache: Option<ArtifactCacheInventory>,
        known: &[Attempt],
        draining: bool,
    ) -> Result<LeaseState> {
        self.heartbeat_with_telemetry(now, ttl, id, session, cache, known, draining, Vec::new())
    }

    #[allow(clippy::too_many_arguments)]
    pub fn heartbeat_with_telemetry(
        &mut self,
        now: i64,
        ttl: i64,
        id: &str,
        session: &[u8],
        cache: Option<ArtifactCacheInventory>,
        known: &[Attempt],
        draining: bool,
        telemetry_json: Vec<u8>,
    ) -> Result<LeaseState> {
        self.write(now, |tx| {
            let mut caps: Capabilities = tx
                .query_row(
                    "SELECT caps FROM workers WHERE id=?1 AND session=?2 AND expires_at > ?3 AND mode<>3",
                    params![id, session, now],
                    |row| message(row, 0),
                )
                .optional()?
                .ok_or(Error::Rpc(
                    Code::FailedPrecondition,
                    "worker session is not live",
                ))?;
            if cache.is_some() { caps.cache = cache; }
            if !telemetry_json.is_empty() { caps.telemetry_json = telemetry_json; }
            let changed = tx.execute(
                "UPDATE workers SET seen_at=?1, expires_at=?2, caps=?5, local_drain=?6
                 WHERE id=?3 AND session=?4 AND expires_at > ?1 AND mode<>3",
                params![now, now + ttl, id, session, caps.encode_to_vec(), draining],
            )?;
            live(changed == 1)?;
            for attempt in known {
                tx.execute(
                    "UPDATE jobs SET lease_until=?1 WHERE id=?2 AND attempt=?3 AND worker_id=?4
                     AND state IN (2,3) AND lease_until IS NOT NULL",
                    params![now + ttl, attempt.job_id as i64, attempt.attempt, id],
                )?;
            }
            lease_state(tx, id)
        })
    }

    pub fn set_worker_mode(&mut self, now: i64, id: &str, mode: WorkerMode) -> Result<Worker> {
        self.write(now, |tx| {
            if tx.execute(
                "UPDATE workers SET mode=?1, expires_at=CASE WHEN ?1=3 THEN min(expires_at,?3)
                 ELSE expires_at END WHERE id=?2",
                params![mode as i32, id, now],
            )? == 0
            {
                return Err(Error::Rpc(Code::NotFound, "unknown worker"));
            }
            expire(tx, now)?;
            Ok(tx.query_row(
                &format!("SELECT {WORKER_COLUMNS} FROM workers WHERE id=?2"),
                params![now, id],
                worker,
            )?)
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
            let outstanding: u64 = tx.query_row(
                "SELECT count(*) FROM jobs WHERE state IN (1,2,3)",
                [],
                |r| r.get(0),
            )?;
            if outstanding >= 10_000 {
                return Err(Error::Rpc(
                    Code::ResourceExhausted,
                    "outstanding job quota exhausted",
                ));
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
        self.write_with_energy(now, |tx, energy| {
            require_live(tx, now, id, session)?;
            let active = {
                let mut stmt = tx.prepare_cached(
                    "SELECT id, state, task, attempt, reservation, execution_id FROM jobs
                     WHERE worker_id=?1 AND state IN (2,3) ORDER BY id",
                )?;
                stmt.query_map([id], assignment)?.collect::<rusqlite::Result<Vec<_>>>()?
            };
            if let Some(missing) = active.iter().find(|job| {
                !known.is_some_and(|known| known.iter().any(|attempt| {
                    attempt.job_id == job.job_id && attempt.attempt == job.attempt
                }))
            }) {
                return with_checkpoints(tx, now, id, missing.clone()).map(Some);
            }
            let (paused, recovery, expires): (bool, bool, i64) = tx.query_row(
                "SELECT mode<>1 OR local_drain<>0 OR ?2-seen_at >= (expires_at-seen_at)/2,
                    recovery, expires_at FROM workers WHERE id=?1",
                params![id, now], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )?;
            if paused { return Ok(None); }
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
                     WHERE j.state=1 AND j.retry_at<=?2 AND (j.os IS NULL OR
                        ((j.os='' OR j.os=w.os) AND (j.arch='' OR j.arch=w.arch)))
                     ORDER BY j.id",
                )?;
                let mut rows = stmt.query(params![id, now])?;
                let mut candidate = None;
                while let Some(row) = rows.next()? {
                    let task: Task = message(row, 1)?;
                    if !recovery && task.checkpoint.is_some() { continue; }
                    if known.is_none() && task.resources.is_some() {
                        continue;
                    }
                    let Some(reservation) = resources::reserve(&capacity, &reservations, task.resources.as_ref()) else { continue; };
                    if !task.inputs.is_empty() || !task.outputs.is_empty() {
                        if known.is_none() || !artifact_worker_can_run(tx, id, &task)? {
                            continue;
                        }
                        if !task.inputs.is_empty() && energy.is_none() {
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
                    let mut placement_reason=if task.inputs.is_empty() {
                        "FIFO: oldest ready task compatible with available resources".to_owned()
                    } else {
                        "compatible worker with lowest compute-plus-transfer estimate; worker ID breaks ties".to_owned()
                    };
                    if let Some(scheduler) = energy.as_mut() {
                        if peers.is_none() { peers = Some(placement_workers(tx,now)?); }
                        let workers=peers.as_deref().unwrap_or_default();
                        let candidates: Vec<_> = workers.iter().filter(|peer|peer.eligible(&task)).map(|peer|peer.energy_candidate(&task)).collect();
                        let Some(decision)=scheduler.select(now.max(0) as u64,&energy_task_class(&task),&candidates) else {continue;};
                        if decision.worker_id != id {continue;}
                        placement_reason=serde_json::to_string(&decision).unwrap_or_default();
                    }
                    candidate = Some((row.get::<_, i64>(0)?, reservation, placement_reason));
                    break;
                }
                candidate
            };
            let Some((job_id, reservation, placement_reason)) = candidate else { return Ok(None); };
            let task = tx.query_row(
                "UPDATE jobs SET state=?1, worker_id=?2, attempt=attempt+1, reason=?7, reservation=?4,
                    execution_id=randomblob(16),
                    lease_until=CASE WHEN ?5 THEN ?6 END, retry_at=0, result=NULL, logs=NULL, logs_expired=0,
                    artifact_results=NULL
                 WHERE id=?3 AND state=1 RETURNING id, state, task, attempt, reservation, execution_id",
                params![RUNNING, id, job_id, reservation.encode_to_vec(), recovery, expires, placement_reason], assignment,
            )?;
            tracing::info!(event="scheduler_assignment", job_id, attempt=task.attempt, execution_id=%hex::encode(&task.execution_id), worker_id=id, reason=%placement_reason);
            with_checkpoints(tx, now, id, task).map(Some)
        })
    }

    pub fn report_needs_verification(
        &mut self,
        now: i64,
        id: &str,
        session: &[u8],
        request: &ReportRequest,
    ) -> Result<bool> {
        let fingerprint = Sha256::digest(request.encode_to_vec());
        self.write(now, |tx| {
            Ok(check_report(tx, now, id, session, request, fingerprint.as_slice())?.is_some())
        })
    }

    pub fn report(
        &mut self,
        now: i64,
        id: &str,
        session: &[u8],
        request: ReportRequest,
    ) -> Result<()> {
        let fingerprint = Sha256::digest(request.encode_to_vec());
        let job_id = request.job_id as i64;
        let observation = self.write(now, |tx| {
            let Some((state, task)) = check_report(tx, now, id, session, &request, fingerprint.as_slice())? else {
                return Ok(None);
            };
            let summary = request.result.as_ref().expect("validated report summary");
            let logs = request
                .logs
                .as_ref()
                .expect("validated report logs")
                .encode_to_vec();
            let artifacts = ArtifactResults {
                outputs: request.outputs,
                execution_metadata: request.execution_metadata,
                result_manifest: request.result_manifest,
            };
            let success = summary.exit_code == Some(0) && summary.error.is_empty();
            let mut paths = std::collections::HashSet::new();
            if artifacts.outputs.iter().any(|output| {
                !paths.insert(&output.path) || !task.outputs.iter().any(|declared| {
                    declared.path == output.path && output.artifact.as_ref().is_some_and(|value| {
                        value.kind == declared.kind || value.kind == mesh_protocol::v1::ArtifactKind::DirectoryManifest as i32
                    })
                })
            }) || (state == RUNNING && success && paths.len() != task.outputs.len()) {
                return Err(Error::Rpc(Code::InvalidArgument, "report does not match declared outputs"));
            }
            let failure = classify(summary, state == CANCELLING);
            let retry = state == RUNNING
                && request.attempt < task.max_attempts && retryable(&task, failure, summary);
            let next = if state == CANCELLING {
                JobState::Cancelled
            } else if retry {
                JobState::Queued
            } else if success {
                JobState::Succeeded
            } else {
                JobState::Failed
            };
            let retry_at = if retry { retry_time(now, &task, request.attempt) } else { 0 };
            tx.execute(
                "UPDATE jobs SET state=?1, result=?2, logs=?3, logs_expired=0, artifact_results=?4, lease_until=NULL,
                    retry_at=?5, failure=CASE WHEN ?6=0 THEN failure ELSE ?6 END, worker_id=CASE WHEN ?1=1 THEN NULL ELSE worker_id END,
                    reservation=CASE WHEN ?1=1 THEN NULL ELSE reservation END,
                    reason=CASE WHEN ?1=1 THEN 'retry scheduled after failure' ELSE reason END
                 WHERE id=?7",
                params![next as i32, summary.encode_to_vec(), logs,
                    if retry { Vec::new() } else { artifacts.encode_to_vec() },
                    retry_at, failure as i32, job_id],
            )?;
            tx.execute(
                "INSERT INTO report_receipts VALUES (?1,?2,?3,?4,?5)",
                params![job_id, request.attempt, id, session, fingerprint.as_slice()],
            )?;
            tx.execute("UPDATE monitor_events SET duration_ms=?1,failure=?3,exit_code=?4,signal=?5,error=substr(?6,1,8192) WHERE id=(SELECT max(id) FROM monitor_events WHERE job_id=?2)",params![summary.duration_ms,job_id,failure as i32,summary.exit_code,summary.signal,summary.error])?;
            tracing::info!(event="task_report", job_id, attempt=request.attempt, execution_id=%hex::encode(&request.execution_id), worker_id=id, state=next as i32, duration_ms=summary.duration_ms);
            Ok((next == JobState::Succeeded && summary.duration_ms > 0).then(|| (energy_task_class(&task),summary.duration_ms)))
        })?;
        if let (Some(scheduler), Some((class, duration))) = (&mut self.energy, observation) {
            scheduler.observe(now.max(0) as u64, id, &class, duration);
        }
        Ok(())
    }

    pub fn publish_checkpoint(
        &mut self,
        now: i64,
        id: &str,
        session: &[u8],
        request: PublishCheckpointRequest,
    ) -> Result<()> {
        self.write(now, |tx| {
            require_live(tx, now, id, session)?;
            let job_id = request.job_id as i64;
            let (task, reservation, os, arch): (Task, Option<mesh_protocol::v1::Reservation>, String, String) = tx.query_row(
                "SELECT j.task, j.reservation, w.os, w.arch FROM jobs j JOIN workers w ON w.id=j.worker_id
                 WHERE j.id=?1 AND j.attempt=?2 AND w.id=?3 AND j.execution_id=?4 AND j.state=2",
                params![job_id, request.attempt, id, request.execution_id],
                |row| Ok((message(row, 0)?, optional_message(row, 1)?, row.get(2)?, row.get(3)?)),
            ).optional()?.ok_or_else(stale_attempt)?;
            let policy = task.checkpoint.ok_or(Error::Rpc(Code::FailedPrecondition, "checkpointing is disabled"))?;
            let artifact = request.artifact.expect("validated checkpoint").encode_to_vec();
            let sequence = request.sequence as i64;
            let latest: Option<(i64, Vec<u8>)> = tx.query_row(
                "SELECT sequence, artifact FROM checkpoints WHERE job_id=?1 AND attempt=?2 ORDER BY sequence DESC LIMIT 1",
                params![job_id, request.attempt], |row| Ok((row.get(0)?, row.get(1)?)),
            ).optional()?;
            if let Some((previous, bytes)) = latest {
                if sequence == previous && bytes == artifact {
                    return Ok(());
                }
                if sequence <= previous {
                    return Err(Error::Rpc(Code::FailedPrecondition, "checkpoint sequence is stale or conflicting"));
                }
            }
            let backend = reservation_backend(reservation.as_ref());
            tx.execute(
                "INSERT INTO checkpoints VALUES (?1,?2,?3,?4,?5,?6,?7,?8)",
                params![job_id, request.attempt, sequence, artifact, os, arch, backend, now],
            )?;
            tx.execute(
                "DELETE FROM checkpoints WHERE job_id=?1 AND backend=?2 AND (?3 OR (os=?4 AND arch=?5))
                 AND (attempt, sequence) NOT IN (
                    SELECT attempt, sequence FROM checkpoints WHERE job_id=?1 AND backend=?2
                       AND (?3 OR (os=?4 AND arch=?5)) ORDER BY attempt DESC, sequence DESC LIMIT 3
                 )",
                params![job_id, backend, policy.portable, os, arch],
            )?;
            Ok(())
        })
    }

    pub fn cancel(&mut self, now: i64, id: i64) -> Result<Job> {
        self.write(now, |tx| {
            tx.execute(
                "UPDATE jobs SET state=CASE WHEN state=?1 THEN ?2 ELSE ?3 END,
                    reason='cancel requested', retry_at=0, failure=CASE WHEN state=1 THEN 6 ELSE failure END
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
            tx.query_row(
                "SELECT CASE WHEN logs_expired=0 THEN logs END FROM jobs WHERE id=?1",
                [id],
                |row| optional_message(row, 0),
            )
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
        let mut stmt = self.conn.prepare(&format!(
            "SELECT {WORKER_COLUMNS} FROM workers WHERE id > ?2 ORDER BY id LIMIT ?3"
        ))?;
        Ok(stmt
            .query_map(params![now, after_id, limit], worker)?
            .collect::<rusqlite::Result<_>>()?)
    }
}

const WORKER_COLUMNS: &str = "id, name, caps, expires_at > ?1 AND mode<>3, seen_at,
    CASE WHEN expires_at<=?1 OR mode=3 THEN 3 WHEN ?1-seen_at >= (expires_at-seen_at)/2 THEN 2 ELSE 1 END,
    CASE WHEN mode=1 AND local_drain<>0 THEN 2 ELSE mode END,
    (SELECT count(*) FROM jobs WHERE worker_id=workers.id AND state IN (2,3))";

fn worker(row: &Row<'_>) -> rusqlite::Result<Worker> {
    Ok(Worker {
        id: row.get(0)?,
        name: row.get(1)?,
        capabilities: Some(message(row, 2)?),
        online: row.get(3)?,
        last_seen_at_ms: row.get(4)?,
        health: row.get::<_, i32>(5)?,
        mode: row.get::<_, i32>(6)?,
        active_attempts: row.get(7)?,
    })
}

fn expire(conn: &Connection, now: i64) -> rusqlite::Result<()> {
    let mut stmt = conn.prepare_cached(
        "SELECT j.id, j.state, j.attempt, j.task FROM jobs j JOIN workers w ON w.id=j.worker_id
         WHERE j.state IN (2,3) AND (w.expires_at<=?1 OR w.mode=3 OR j.lease_until<=?1)",
    )?;
    let expired = stmt
        .query_map([now], |row| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, i32>(1)?,
                row.get::<_, u32>(2)?,
                message::<Task>(row, 3)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for (id, state, attempt, task) in expired {
        let (next, reason, retry_at, failure) = if state == CANCELLING {
            (
                JobState::Cancelled,
                "lease ended during cancellation",
                0,
                FailureClass::Cancelled,
            )
        } else if attempt < task.max_attempts {
            (
                JobState::Queued,
                "retry scheduled after lease ended",
                retry_time(now, &task, attempt),
                FailureClass::LeaseLost,
            )
        } else {
            (
                JobState::Lost,
                "lease ended before reporting a result",
                0,
                FailureClass::LeaseLost,
            )
        };
        conn.execute(
            "UPDATE jobs SET state=?1, reason=?2, retry_at=?3, failure=?4, lease_until=NULL,
                worker_id=CASE WHEN ?1=1 THEN NULL ELSE worker_id END,
                reservation=CASE WHEN ?1=1 THEN NULL ELSE reservation END
             WHERE id=?5",
            params![next as i32, reason, retry_at, failure as i32, id],
        )?;
    }
    Ok(())
}

fn retry_time(now: i64, task: &Task, attempt: u32) -> i64 {
    let (base, max) = task.retry.as_ref().map_or((1_000, 30_000), |p| {
        (i64::from(p.initial_backoff_ms), i64::from(p.max_backoff_ms))
    });
    now.saturating_add((base * (1i64 << attempt.saturating_sub(1).min(4))).min(max))
}

fn classify(summary: &ResultSummary, cancelled: bool) -> FailureClass {
    if cancelled {
        return FailureClass::Cancelled;
    }
    if summary.exit_code == Some(0) && summary.error.is_empty() {
        return FailureClass::Unspecified;
    }
    match FailureClass::try_from(summary.failure).unwrap_or_default() {
        FailureClass::WorkerError => FailureClass::WorkerError,
        FailureClass::ApplicationExit => FailureClass::ApplicationExit,
        FailureClass::Transfer => FailureClass::Transfer,
        FailureClass::Integrity => FailureClass::Integrity,
        FailureClass::Interrupted => FailureClass::Interrupted,
        _ if summary.exit_code.is_some() || summary.signal.is_some() => {
            FailureClass::ApplicationExit
        }
        _ => FailureClass::WorkerError,
    }
}

fn retryable(task: &Task, failure: FailureClass, summary: &ResultSummary) -> bool {
    failure == FailureClass::Interrupted
        || task.retry.as_ref().is_some_and(|policy| match failure {
            FailureClass::WorkerError | FailureClass::Transfer => policy.retry_worker_errors,
            FailureClass::ApplicationExit => summary
                .exit_code
                .is_some_and(|code| policy.retry_exit_codes.contains(&code)),
            _ => false,
        })
}

fn check_report(
    conn: &Connection,
    now: i64,
    id: &str,
    session: &[u8],
    request: &ReportRequest,
    fingerprint: &[u8],
) -> Result<Option<(i32, Task)>> {
    let job_id = request.job_id as i64;
    let receipt = conn.query_row(
        "SELECT worker_id, session, fingerprint FROM report_receipts WHERE job_id=?1 AND attempt=?2",
        params![job_id, request.attempt],
        |row| Ok((row.get::<_, String>(0)?, row.get::<_, Vec<u8>>(1)?, row.get::<_, Vec<u8>>(2)?)),
    ).optional()?;
    if let Some((worker, nonce, digest)) = receipt {
        return if worker == id && nonce == session && digest == fingerprint {
            Ok(None)
        } else {
            Err(stale_attempt())
        };
    }
    require_live(conn, now, id, session)?;
    let active = conn
        .query_row(
            "SELECT state, task FROM jobs WHERE id=?1 AND attempt=?2 AND worker_id=?3
            AND (execution_id=?4 OR (length(?4)=0 AND lease_until IS NULL)) AND state IN (2,3)",
            params![job_id, request.attempt, id, request.execution_id],
            |row| Ok((row.get(0)?, message(row, 1)?)),
        )
        .optional()?;
    active.map(Some).ok_or_else(stale_attempt)
}

fn stale_attempt() -> Error {
    Error::Rpc(
        Code::FailedPrecondition,
        "assignment is no longer active or report conflicts",
    )
}

fn validate_recovery(conn: &Connection) -> anyhow::Result<()> {
    use anyhow::ensure;
    let check: String = conn.query_row("PRAGMA quick_check(1)", [], |row| row.get(0))?;
    ensure!(check == "ok", "SQLite quick_check: {check}");
    let mut foreign_keys = conn.prepare("PRAGMA foreign_key_check")?;
    ensure!(
        foreign_keys.query([])?.next()?.is_none(),
        "invalid database foreign keys"
    );
    let invalid: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM jobs WHERE
            (state=1 AND attempt>=max_attempts) OR (state NOT IN (2,3) AND lease_until IS NOT NULL)
            OR (lease_until IS NOT NULL AND (execution_id IS NULL OR lease_until<=0))
            OR (state IN (2,3) AND (lease_until IS NOT NULL) <>
                 (SELECT recovery FROM workers WHERE workers.id=jobs.worker_id))
          UNION ALL SELECT 1 FROM checkpoints c JOIN jobs j ON j.id=c.job_id WHERE c.attempt>j.attempt
          UNION ALL SELECT 1 FROM report_receipts r JOIN jobs j ON j.id=r.job_id
              WHERE r.attempt>j.attempt OR (r.attempt=j.attempt AND j.state IN (2,3)))",
        [], |row| row.get(0),
    )?;
    ensure!(
        !invalid,
        "inconsistent persisted leases, jobs, receipts, or checkpoints"
    );
    let mut workers = conn.prepare("SELECT caps, os, arch FROM workers")?;
    let mut worker_rows = workers.query([])?;
    while let Some(row) = worker_rows.next()? {
        let caps: Capabilities = message(row, 0)?;
        ensure!(
            caps.os == row.get::<_, String>(1)? && caps.arch == row.get::<_, String>(2)?,
            "persisted worker platform differs from its capabilities"
        );
    }
    let mut jobs =
        conn.prepare("SELECT task, max_attempts, reservation FROM jobs WHERE state IN (1,2,3)")?;
    let mut rows = jobs.query([])?;
    while let Some(row) = rows.next()? {
        let task: Task = message(row, 0)?;
        let _: Option<mesh_protocol::v1::Reservation> = optional_message(row, 2)?;
        ensure!(
            task.max_attempts == row.get::<_, u32>(1)? && !task.argv.is_empty(),
            "invalid persisted task"
        );
    }
    let mut checkpoints = conn.prepare("SELECT artifact FROM checkpoints")?;
    let mut rows = checkpoints.query([])?;
    while let Some(row) = rows.next()? {
        let artifact: ArtifactDescriptor = message(row, 0)?;
        ensure!(
            artifact.kind == mesh_protocol::v1::ArtifactKind::Checkpoint as i32
                && artifact.digest.parse::<mesh_artifact::Digest>().is_ok(),
            "invalid persisted checkpoint descriptor"
        );
    }
    Ok(())
}

fn with_checkpoints(
    conn: &Connection,
    now: i64,
    id: &str,
    mut task: AssignedTask,
) -> Result<AssignedTask> {
    if let Some(policy) = task.checkpoint.as_ref() {
        let mut stmt = conn.prepare_cached(
            "SELECT c.artifact, c.attempt, c.sequence, c.published_at
               FROM checkpoints c JOIN workers w ON w.id=?2
              WHERE c.job_id=?1 AND c.attempt<?3 AND c.backend=?4
                AND (?5 OR (c.os=w.os AND c.arch=w.arch))
              ORDER BY c.attempt DESC, c.sequence DESC LIMIT 3",
        )?;
        task.checkpoints = stmt
            .query_map(
                params![
                    task.job_id as i64,
                    id,
                    task.attempt,
                    reservation_backend(task.reservation.as_ref()),
                    policy.portable
                ],
                |row| checkpoint_row(row, 0),
            )?
            .collect::<rusqlite::Result<_>>()?;
    }
    if !task.execution_id.is_empty() {
        let deadline: Option<i64> = conn.query_row(
            "SELECT lease_until FROM jobs WHERE id=?1",
            [task.job_id as i64],
            |row| row.get(0),
        )?;
        if let Some(deadline) = deadline {
            task.valid_for_ms = u32::try_from(deadline.saturating_sub(now)).unwrap_or(0);
        }
    }
    Ok(task)
}

fn reservation_backend(reservation: Option<&mesh_protocol::v1::Reservation>) -> &str {
    reservation
        .and_then(|r| r.gpus.first())
        .map_or("cpu", |gpu| gpu.backend.as_str())
}

fn checkpoint_row(row: &Row<'_>, first: usize) -> rusqlite::Result<Checkpoint> {
    Ok(Checkpoint {
        artifact: Some(message(row, first)?),
        attempt: row.get(first + 1)?,
        sequence: row.get(first + 2)?,
        published_at_ms: row.get(first + 3)?,
    })
}

fn require_live(conn: &Connection, now: i64, id: &str, session: &[u8]) -> Result<()> {
    let valid = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM workers WHERE id=?1 AND session=?2 AND expires_at > ?3 AND mode<>3)",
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

fn lease_state(conn: &Connection, id: &str) -> Result<LeaseState> {
    let mut stmt = conn.prepare_cached(
        "SELECT id, attempt, state FROM jobs WHERE worker_id=?1 AND state IN (2,3) ORDER BY id",
    )?;
    let mut active = Vec::new();
    let mut cancellations = Vec::new();
    let mut rows = stmt.query([id])?;
    while let Some(row) = rows.next()? {
        let attempt = attempt_row(row)?;
        if row.get::<_, i32>(2)? == CANCELLING {
            cancellations.push(attempt);
        }
        active.push(attempt);
    }
    let (draining, recovery) = conn.query_row(
        "SELECT mode<>1 OR local_drain<>0, recovery FROM workers WHERE id=?1",
        [id],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    Ok(LeaseState {
        active,
        cancellations,
        draining,
        recovery,
    })
}

fn attempt_row(row: &Row<'_>) -> rusqlite::Result<Attempt> {
    Ok(Attempt {
        job_id: row.get(0)?,
        attempt: row.get(1)?,
    })
}

struct PlacementWorker {
    id: String,
    caps: Capabilities,
    reservations: Vec<mesh_protocol::v1::Reservation>,
    capacity: mesh_protocol::v1::ResourceCapacity,
    cached: std::collections::HashMap<String, u64>,
    compute_rate: f64,
    recovery: bool,
}

impl PlacementWorker {
    fn eligible(&self, task: &Task) -> bool {
        let artifact_eligible = (task.inputs.is_empty() && task.outputs.is_empty())
            || self
                .caps
                .cache
                .as_ref()
                .is_some_and(|cache| capacity_fits(cache, task));
        (self.recovery || task.checkpoint.is_none())
            && (task.resources.is_none() || self.caps.capacity.is_some())
            && artifact_eligible
            && task.platform.as_ref().is_none_or(|platform| {
                (platform.os.is_empty() || platform.os == self.caps.os)
                    && (platform.arch.is_empty() || platform.arch == self.caps.arch)
            })
            && resources::reserve(&self.capacity, &self.reservations, task.resources.as_ref())
                .is_some()
    }

    fn energy_candidate(&self, task: &Task) -> mesh_scheduler::EnergyCandidate {
        let compute_ms = (1_000.0 * 1_000_000_000.0 / self.compute_rate).ceil() as u64;
        mesh_scheduler::EnergyCandidate {
            worker_id: self.id.clone(),
            telemetry: serde_json::from_slice(&self.caps.telemetry_json).ok(),
            cpu_capacity: self.capacity.cpu_slots,
            active_cpu_slots: self
                .reservations
                .iter()
                .fold(0u32, |a, r| a.saturating_add(r.cpus)),
            requested_cpu_slots: task.resources.as_ref().map_or(1, |r| r.cpus.max(1)),
            gpu_workload: task.resources.as_ref().is_some_and(|r| r.gpu_count > 0),
            active_tasks: self.reservations.len() as u32,
            baseline_execution_ms: compute_ms,
            transfer_ms: self.estimate(task).saturating_sub(compute_ms),
        }
    }

    fn estimate(&self, task: &Task) -> u64 {
        let defaults = ArtifactCacheInventory::default();
        let cache = self.caps.cache.as_ref().unwrap_or(&defaults);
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
    let mut stmt = tx.prepare_cached(
        "SELECT id, caps, recovery FROM workers WHERE expires_at > ?1 AND mode=1 AND local_drain=0
        AND ?1-seen_at < (expires_at-seen_at)/2",
    )?;
    let rows = stmt.query_map([now], |row| {
        Ok((
            row.get::<_, String>(0)?,
            message::<Capabilities>(row, 1)?,
            row.get::<_, bool>(2)?,
        ))
    })?;
    let mut reservations =
        tx.prepare_cached("SELECT reservation FROM jobs WHERE worker_id=?1 AND state IN (2,3)")?;
    let mut workers = Vec::new();
    for row in rows {
        let (id, caps, recovery) = row?;
        let defaults = ArtifactCacheInventory::default();
        let cache = caps.cache.as_ref().unwrap_or(&defaults);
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
            recovery,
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
        execution_id: row.get::<_, Option<Vec<u8>>>(10)?.unwrap_or_default(),
        retry_at_ms: row.get(11)?,
        last_failure: row.get(12)?,
        latest_checkpoint: if row.get_ref(13)?.as_blob().is_ok() {
            Some(checkpoint_row(row, 13)?)
        } else {
            None
        },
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
        checkpoint: task.checkpoint,
        execution_id: row.get::<_, Option<Vec<u8>>>(5)?.unwrap_or_default(),
        ..Default::default()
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

fn energy_task_class(task: &Task) -> String {
    // Exact command, allocation, platform and input content. This deliberately
    // avoids generalizing unrelated native workloads or mixing different shapes.
    let mut comparable = task.clone();
    comparable.max_attempts = 0;
    comparable.retry = None;
    comparable.checkpoint = None;
    format!("{:x}", Sha256::digest(comparable.encode_to_vec()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use mesh_protocol::v1::{Platform, ResultSummary};

    #[test]
    fn queue_quota_is_transactional_and_does_not_break_idempotent_retries() {
        let directory = tempfile::tempdir().unwrap();
        let mut store = Store::open(&directory.path().join("queue.db")).unwrap();
        let task = Task {
            argv: vec!["/bin/true".into()],
            max_attempts: 1,
            ..Default::default()
        };
        let first = store.submit(1, task.clone(), Some(vec![1; 16])).unwrap();
        store.conn.execute("WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<9999) INSERT INTO jobs(task,max_attempts,state,submitted_at) SELECT ?1,1,1,1 FROM n", [task.encode_to_vec()]).unwrap();
        assert!(matches!(
            store.submit(2, task.clone(), Some(vec![2; 16])),
            Err(Error::Rpc(Code::ResourceExhausted, _))
        ));
        assert_eq!(
            store.submit(2, task, Some(vec![1; 16])).unwrap().id,
            first.id
        );
    }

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
        store
            .register(10, 10, worker, &old, "", &caps, false)
            .unwrap();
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
            store.register(14, 10, worker, &new, "", &caps, false),
            Err(Error::Rpc(Code::Aborted, _))
        ));
        store
            .register(20, 3000, worker, &new, "", &caps, false)
            .unwrap();
        let second = store.acquire(1020, worker, &new, None).unwrap().unwrap();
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
            store.report(1022, worker, &old, report.clone()),
            Err(Error::Rpc(Code::FailedPrecondition, _))
        ));
        assert!(matches!(
            store.report(1022, worker, &new, report.clone()),
            Err(Error::Rpc(Code::FailedPrecondition, _))
        ));
        report.attempt = 2;
        store.report(1023, worker, &new, report.clone()).unwrap();
        store.report(1024, worker, &new, report).unwrap();
        assert_eq!(
            store.cancel(1025, job.id as i64).unwrap().state,
            JobState::Succeeded as i32
        );
    }

    #[test]
    fn heartbeat_renews_only_acknowledged_attempts_and_backoff_survives_restart() {
        use mesh_protocol::v1::{ResourceCapacity, RetryPolicy};
        let directory = DatabaseDirectory::new();
        let path = directory.0.join("test.db");
        let mut store = Store::open(&path).unwrap();
        let id = "worker";
        let session = [9; 16];
        let caps = Capabilities {
            cpu_parallelism: 2,
            capacity: Some(ResourceCapacity {
                cpu_slots: 2,
                max_concurrency: 2,
                ..Default::default()
            }),
            ..Default::default()
        };
        store
            .register(1000, 200, id, &session, "worker", &caps, true)
            .unwrap();
        let task = Task {
            max_attempts: 3,
            argv: vec!["echo".into()],
            retry: Some(RetryPolicy {
                initial_backoff_ms: 100,
                max_backoff_ms: 150,
                ..Default::default()
            }),
            ..Default::default()
        };
        let first_job = store.submit(1001, task.clone(), None).unwrap().id;
        let second_job = store.submit(1001, task, None).unwrap().id;
        let first = store
            .acquire(1002, id, &session, Some(&[]))
            .unwrap()
            .unwrap();
        let known = [Attempt {
            job_id: first.job_id,
            attempt: first.attempt,
        }];
        let second = store
            .acquire(1003, id, &session, Some(&known))
            .unwrap()
            .unwrap();
        assert_eq!((first.job_id, second.job_id), (first_job, second_job));
        assert_ne!(first.execution_id, second.execution_id);
        store
            .heartbeat(1100, 200, id, &session, None, &known, false)
            .unwrap();
        drop(store);
        let mut store = Store::open(&path).unwrap();
        let still_active = store
            .heartbeat(1200, 200, id, &session, None, &known, false)
            .unwrap();
        assert_eq!(still_active.active, known);
        let waiting = store.get(1200, second_job as i64).unwrap();
        assert_eq!(waiting.state, QUEUED);
        assert_eq!(waiting.retry_at_ms, 1300);
        assert_eq!(waiting.last_failure, FailureClass::LeaseLost as i32);
        assert!(
            store
                .acquire(1299, id, &session, Some(&known))
                .unwrap()
                .is_none()
        );
        store
            .heartbeat(1300, 200, id, &session, None, &known, false)
            .unwrap();
        let retry = store
            .acquire(1300, id, &session, Some(&known))
            .unwrap()
            .unwrap();
        assert_eq!(retry.attempt, 2);
        assert_ne!(retry.execution_id, second.execution_id);
        let stale = ReportRequest {
            execution_id: second.execution_id,
            job_id: second.job_id,
            attempt: second.attempt,
            logs: Some(JobLogs::default()),
            result: Some(ResultSummary {
                exit_code: Some(0),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(matches!(
            store.report(1301, id, &session, stale),
            Err(Error::Rpc(Code::FailedPrecondition, _))
        ));
        store.disconnect(1302, id, &session).unwrap();
        assert_eq!(
            store.get(1302, second.job_id as i64).unwrap().retry_at_ms,
            1452
        );
    }

    #[test]
    fn recovery_rejects_inconsistent_persisted_attempts() {
        let directory = DatabaseDirectory::new();
        let path = directory.0.join("test.db");
        let mut store = Store::open(&path).unwrap();
        store
            .submit(
                10,
                Task {
                    argv: vec!["echo".into()],
                    max_attempts: 2,
                    ..Default::default()
                },
                None,
            )
            .unwrap();
        store
            .conn
            .execute("UPDATE jobs SET lease_until=123", [])
            .unwrap();
        drop(store);
        let error = Store::open(&path)
            .err()
            .expect("inconsistent state must fail recovery");
        assert!(format!("{error:#}").contains("inconsistent persisted leases"));
    }

    #[test]
    fn checkpoints_are_ordered_fenced_and_filtered_by_compatibility() {
        use mesh_protocol::v1::{
            ArtifactKind, CheckpointPolicy, GpuDevice, ResourceCapacity, ResourceRequest,
            RetryPolicy,
        };
        for (portable, target_backend, expected) in
            [(false, "cuda", 0), (true, "cuda", 3), (true, "metal", 0)]
        {
            let directory = DatabaseDirectory::new();
            let path = directory.0.join("test.db");
            let mut store = Store::open(&path).unwrap();
            let caps = |os: &str, arch: &str, backend: &str| Capabilities {
                os: os.into(),
                arch: arch.into(),
                cpu_parallelism: 1,
                capacity: Some(ResourceCapacity {
                    cpu_slots: 1,
                    max_concurrency: 1,
                    gpus: vec![GpuDevice {
                        id: "0".into(),
                        backend: backend.into(),
                        ..Default::default()
                    }],
                    ..Default::default()
                }),
                ..Default::default()
            };
            let source = [1; 16];
            let target = [2; 16];
            store
                .register(
                    1,
                    1000,
                    "source",
                    &source,
                    "",
                    &caps("linux", "x86_64", "cuda"),
                    true,
                )
                .unwrap();
            store
                .register(
                    1,
                    1000,
                    "target",
                    &target,
                    "",
                    &caps("macos", "aarch64", target_backend),
                    true,
                )
                .unwrap();
            let job = store
                .submit(
                    2,
                    Task {
                        argv: vec!["program".into()],
                        max_attempts: 2,
                        resources: Some(ResourceRequest {
                            gpu_count: 1,
                            ..Default::default()
                        }),
                        retry: Some(RetryPolicy {
                            initial_backoff_ms: 100,
                            max_backoff_ms: 100,
                            ..Default::default()
                        }),
                        checkpoint: Some(CheckpointPolicy {
                            portable,
                            format: "app-v1".into(),
                            ..Default::default()
                        }),
                        ..Default::default()
                    },
                    None,
                )
                .unwrap()
                .id;
            let first = store
                .acquire(3, "source", &source, Some(&[]))
                .unwrap()
                .unwrap();
            let publish = |sequence| PublishCheckpointRequest {
                job_id: job,
                attempt: 1,
                execution_id: first.execution_id.clone(),
                sequence,
                artifact: Some(ArtifactDescriptor {
                    digest: format!("sha256:{sequence:064x}"),
                    kind: ArtifactKind::Checkpoint as i32,
                    size: 512,
                }),
                ..Default::default()
            };
            for sequence in 1..=4 {
                store
                    .publish_checkpoint(4, "source", &source, publish(sequence))
                    .unwrap();
            }
            store
                .publish_checkpoint(5, "source", &source, publish(4))
                .unwrap();
            let mut conflict = publish(4);
            conflict.artifact.as_mut().unwrap().size = 513;
            assert!(matches!(
                store.publish_checkpoint(5, "source", &source, conflict),
                Err(Error::Rpc(Code::FailedPrecondition, _))
            ));
            assert!(matches!(
                store.publish_checkpoint(5, "source", &source, publish(3)),
                Err(Error::Rpc(Code::FailedPrecondition, _))
            ));
            store.disconnect(6, "source", &source).unwrap();
            drop(store);
            let mut store = Store::open(&path).unwrap();
            let retry = store
                .acquire(107, "target", &target, Some(&[]))
                .unwrap()
                .unwrap();
            assert_eq!(retry.attempt, 2);
            assert_eq!(retry.checkpoints.len(), expected);
            if expected > 0 {
                assert_eq!(
                    retry
                        .checkpoints
                        .iter()
                        .map(|c| c.sequence)
                        .collect::<Vec<_>>(),
                    [4, 3, 2]
                );
            }
            assert!(matches!(
                store.publish_checkpoint(108, "target", &target, publish(10)),
                Err(Error::Rpc(Code::FailedPrecondition, _))
            ));
        }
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
            .register(10, 100, "worker", &session, "", &caps, false)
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
            .register(
                1,
                100,
                "fast",
                &session,
                "",
                &caps(false, 2_000_000_000u64),
                false,
            )
            .unwrap();
        store
            .register(
                1,
                10,
                "cached",
                &session,
                "",
                &caps(true, 500_000_000u64),
                false,
            )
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
            .register(10, 100, "test", &session, "", &caps, false)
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
            store
                .heartbeat(17, 100, "test", &session, None, &[], false)
                .unwrap()
                .cancellations,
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

    #[test]
    fn energy_placement_overrides_artifact_speed_and_learns_accepted_results_once() {
        use mesh_protocol::v1::{ArtifactInput, ArtifactKind};
        use mesh_scheduler::{EnergyConfig, OptimizationMode, ResourcePolicy};
        let directory = DatabaseDirectory::new();
        let mut store = Store::open(&directory.0.join("energy.db")).unwrap();
        let mut config = EnergyConfig {
            mode: OptimizationMode::Energy,
            ..EnergyConfig::default()
        };
        config.workers.insert(
            "fast".into(),
            ResourcePolicy {
                estimated_active_watts: Some(100.0),
                ..ResourcePolicy::default()
            },
        );
        config.workers.insert(
            "efficient".into(),
            ResourcePolicy {
                estimated_active_watts: Some(10.0),
                ..ResourcePolicy::default()
            },
        );
        store.configure_energy(config).unwrap();
        let session = [7; 16];
        let object = ArtifactDescriptor {
            digest: format!("sha256:{}", "a".repeat(64)),
            size: 1,
            kind: ArtifactKind::Input as i32,
        };
        for (id, rate) in [("fast", 2_000_000_000u64), ("efficient", 500_000_000)] {
            let caps = Capabilities {
                os: "linux".into(),
                arch: "aarch64".into(),
                cpu_parallelism: 2,
                calibration_json: serde_json::to_vec(
                    &serde_json::json!({"floating_point_ops_per_second":rate}),
                )
                .unwrap(),
                cache: Some(ArtifactCacheInventory {
                    capacity_bytes: Some(1024),
                    artifacts: vec![object.clone()],
                    ..Default::default()
                }),
                ..Default::default()
            };
            store
                .register(1, 100_000, id, &session, "", &caps, false)
                .unwrap();
        }
        let task = Task {
            argv: vec!["echo".into()],
            max_attempts: 1,
            inputs: vec![ArtifactInput {
                artifact: Some(object),
                path: "in".into(),
                executable: false,
            }],
            ..Default::default()
        };
        let job = store.submit(2, task.clone(), None).unwrap();
        assert!(
            store
                .acquire(3, "fast", &session, Some(&[]))
                .unwrap()
                .is_none()
        );
        let assigned = store
            .acquire(3, "efficient", &session, Some(&[]))
            .unwrap()
            .unwrap();
        assert_eq!(assigned.job_id, job.id);
        let reason = store.get(4, job.id as i64).unwrap().reason;
        let decision: mesh_scheduler::EnergyDecision = serde_json::from_str(&reason).unwrap();
        assert_eq!(decision.worker_id, "efficient");
        let report = ReportRequest {
            job_id: assigned.job_id,
            attempt: assigned.attempt,
            result: Some(ResultSummary {
                exit_code: Some(0),
                duration_ms: 3000,
                ..Default::default()
            }),
            logs: Some(JobLogs::default()),
            ..Default::default()
        };
        store
            .report(5, "efficient", &session, report.clone())
            .unwrap();
        store.report(6, "efficient", &session, report).unwrap();
        let caps = Capabilities {
            cpu_parallelism: 2,
            ..Default::default()
        };
        let peer = PlacementWorker {
            id: "efficient".into(),
            capacity: resources::capacity(caps.clone()),
            caps,
            reservations: vec![],
            cached: Default::default(),
            compute_rate: 500_000_000.0,
            recovery: false,
        };
        let prediction = store.energy.as_ref().unwrap().predict(
            7,
            &energy_task_class(&task),
            &peer.energy_candidate(&task),
        );
        assert_eq!(prediction.sustained_execution_ms, 3000);
        assert!(prediction.explanation.contains("1 sustained samples"));
    }

    #[test]
    fn energy_placement_does_not_strand_resource_tasks_on_legacy_workers() {
        use mesh_protocol::v1::{ResourceCapacity, ResourceRequest};
        let directory = DatabaseDirectory::new();
        let mut store = Store::open(&directory.0.join("legacy-energy.db")).unwrap();
        store
            .configure_energy(mesh_scheduler::EnergyConfig::default())
            .unwrap();
        let session = [9; 16];
        let legacy = Capabilities {
            os: "linux".into(),
            arch: "aarch64".into(),
            cpu_parallelism: 8,
            ..Default::default()
        };
        let modern = Capabilities {
            capacity: Some(ResourceCapacity {
                cpu_slots: 8,
                max_concurrency: 1,
                ..Default::default()
            }),
            ..legacy.clone()
        };
        store
            .register(1, 100_000, "a-legacy", &session, "", &legacy, false)
            .unwrap();
        store
            .register(1, 100_000, "z-modern", &session, "", &modern, false)
            .unwrap();
        let task = Task {
            argv: vec!["echo".into()],
            max_attempts: 1,
            resources: Some(ResourceRequest {
                cpus: 2,
                ..Default::default()
            }),
            ..Default::default()
        };
        let job = store.submit(2, task, None).unwrap().id;
        assert!(
            store
                .acquire(3, "a-legacy", &session, None)
                .unwrap()
                .is_none()
        );
        assert_eq!(
            store
                .acquire(4, "z-modern", &session, Some(&[]))
                .unwrap()
                .unwrap()
                .job_id,
            job
        );
    }

    #[test]
    fn telemetry_pauses_new_assignments_without_cancelling_running_attempts() {
        use mesh_hardware::{Reading, Telemetry, ThermalLevel};
        use mesh_scheduler::{EnergyConfig, ResourcePolicy};
        let directory = DatabaseDirectory::new();
        let mut store = Store::open(&directory.0.join("thermal.db")).unwrap();
        store
            .configure_energy(EnergyConfig {
                resources: ResourcePolicy {
                    pause_at_thermal_state: Some(ThermalLevel::Serious),
                    ..ResourcePolicy::default()
                },
                ..EnergyConfig::default()
            })
            .unwrap();
        let session = [5; 16];
        let sample = |now, state| {
            serde_json::to_vec(&Telemetry {
                sampled_at_unix_ms: now,
                thermal_state: Reading::measured(state, "test"),
                ..Telemetry::default()
            })
            .unwrap()
        };
        let caps = Capabilities {
            os: "linux".into(),
            arch: "aarch64".into(),
            cpu_parallelism: 2,
            capacity: Some(mesh_protocol::v1::ResourceCapacity {
                cpu_slots: 2,
                max_concurrency: 2,
                ..Default::default()
            }),
            telemetry_json: sample(1, ThermalLevel::Nominal),
            ..Default::default()
        };
        store
            .register(1, 100_000, "worker", &session, "", &caps, true)
            .unwrap();
        let task = Task {
            argv: vec!["sleep".into(), "1".into()],
            max_attempts: 1,
            ..Default::default()
        };
        let first = store.submit(2, task.clone(), None).unwrap().id;
        store.submit(2, task, None).unwrap();
        let assigned = store
            .acquire(3, "worker", &session, Some(&[]))
            .unwrap()
            .unwrap();
        assert_eq!(first, assigned.job_id);
        let known = vec![Attempt {
            job_id: first,
            attempt: assigned.attempt,
        }];
        let lease = store
            .heartbeat_with_telemetry(
                4,
                100_000,
                "worker",
                &session,
                None,
                &known,
                false,
                sample(4, ThermalLevel::Critical),
            )
            .unwrap();
        assert!(lease.cancellations.is_empty());
        assert_eq!(lease.active, known);
        assert!(
            store
                .acquire(5, "worker", &session, Some(&known))
                .unwrap()
                .is_none()
        );
        assert_eq!(
            store.get(5, first as i64).unwrap().state,
            JobState::Running as i32
        );
        assert_eq!(
            store
                .acquire(6, "worker", &session, Some(&[]))
                .unwrap()
                .unwrap()
                .job_id,
            first
        );
        // Missing telemetry on a legacy heartbeat preserves the previous sample;
        // its age will still expire under the scheduler's freshness policy.
        store
            .heartbeat(7, 100_000, "worker", &session, None, &known, false)
            .unwrap();
        assert!(
            store
                .acquire(8, "worker", &session, Some(&known))
                .unwrap()
                .is_none()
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
