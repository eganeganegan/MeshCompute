use super::*;
use crate::monitor::{Config, job_view, worker_view};
use mesh_protocol::v1::{LiveLogUpdate, MonitorRequest};
use serde_json::{Value, json};

pub(super) fn clock(tx: &Transaction<'_>, now: i64) -> Result<()> {
    tx.execute("UPDATE monitor_settings SET clock_ms=?1", [now])?;
    Ok(())
}

pub(super) fn prune(tx: &Transaction<'_>, now: i64) -> Result<()> {
    tx.execute(
        "DELETE FROM monitor_events WHERE at_ms < ?1-(SELECT retention_ms FROM monitor_settings)",
        [now],
    )?;
    tx.execute("UPDATE jobs SET logs=X'',logs_expired=1 WHERE id IN (SELECT job_id FROM monitor_log_times WHERE at_ms < ?1-(SELECT retention_ms FROM monitor_settings) OR job_id NOT IN (SELECT job_id FROM monitor_log_times ORDER BY at_ms DESC,job_id DESC LIMIT (SELECT log_jobs FROM monitor_settings)))", [now])?;
    tx.execute(
        "DELETE FROM monitor_log_times WHERE NOT EXISTS (SELECT 1 FROM jobs WHERE jobs.id=monitor_log_times.job_id AND logs IS NOT NULL AND logs_expired=0)",
        [],
    )?;
    tx.execute("DELETE FROM monitor_live_logs WHERE at_ms < ?1-(SELECT retention_ms FROM monitor_settings) OR NOT EXISTS (SELECT 1 FROM jobs WHERE jobs.id=monitor_live_logs.job_id AND state IN (2,3)) OR job_id NOT IN (SELECT job_id FROM monitor_live_logs ORDER BY at_ms DESC,job_id DESC LIMIT (SELECT log_jobs FROM monitor_settings))", [now])?;
    Ok(())
}

impl Store {
    pub fn monitoring_config(&self) -> Result<Config> {
        Ok(self.conn.query_row(
            "SELECT max_events,log_jobs,retention_ms FROM monitor_settings",
            [],
            |r| {
                Ok(Config {
                    max_events: r.get(0)?,
                    log_jobs: r.get(1)?,
                    retention_ms: r.get(2)?,
                })
            },
        )?)
    }

    pub fn configure_monitoring(&mut self, now: i64, config: Config) -> Result<Value> {
        self.write(now, |tx| {
            tx.execute("UPDATE monitor_settings SET max_events=?1,log_jobs=?2,retention_ms=?3",params![config.max_events,config.log_jobs,config.retention_ms])?;
            tx.execute("DELETE FROM monitor_events WHERE id NOT IN (SELECT id FROM monitor_events ORDER BY id DESC LIMIT ?1)",[config.max_events])?;
            prune(tx,now)?;
            Ok(json!({"schema_version":1,"config":config}))
        })
    }

    pub fn publish_logs(
        &mut self,
        now: i64,
        id: &str,
        session: &[u8],
        update: LiveLogUpdate,
    ) -> Result<()> {
        self.write(now, |tx| {
            require_live(tx,now,id,session)?;
            let active:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM jobs WHERE id=?1 AND attempt=?2 AND execution_id=?3 AND worker_id=?4 AND state IN (2,3))",params![update.job_id,update.attempt,update.execution_id,id],|r|r.get(0))?;
            if !active {return Err(stale_attempt());}
            let logs=update.logs.expect("validated live logs").encode_to_vec();
            // At most one bounded prefix per active job; final report remains authoritative.
            tx.execute("INSERT INTO monitor_live_logs VALUES(?1,?2,?3,?4,?5) ON CONFLICT(job_id) DO UPDATE SET logs=excluded.logs,at_ms=excluded.at_ms",params![update.job_id,update.attempt,update.execution_id,logs,now])?;
            Ok(())
        })
    }

    pub fn monitored_logs(&mut self, now: i64, id: i64) -> Result<JobLogs> {
        let live = self
            .conn
            .query_row(
                "SELECT logs FROM monitor_live_logs WHERE job_id=?1",
                [id],
                |r| message(r, 0),
            )
            .optional()?;
        match live {
            Some(logs) => Ok(logs),
            None => self.logs(now, id),
        }
    }

    pub fn monitor(&mut self, now: i64, req: MonitorRequest) -> Result<Value> {
        let limit = req.limit.clamp(1, 200);
        let config = self.monitoring_config()?;
        if req.topic == "config" {
            return Ok(json!({"schema_version":1,"config":config}));
        }
        let counts: Value = {
            let mut stmt = self
                .conn
                .prepare("SELECT state,count FROM monitor_job_counts")?;
            let pairs = stmt
                .query_map([], |r| Ok((r.get::<_, i32>(0)?, r.get::<_, u64>(1)?)))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            json!(
                pairs
                    .into_iter()
                    .map(|(s, n)| (crate::monitor::state_name(s), json!(n)))
                    .collect::<serde_json::Map<_, _>>()
            )
        };
        let total_workers: u64 = self
            .conn
            .query_row("SELECT count(*) FROM workers", [], |r| r.get(0))?;
        let online_workers: u64 = self.conn.query_row(
            "SELECT count(*) FROM workers WHERE expires_at>?1 AND mode<>3",
            [now],
            |r| r.get(0),
        )?;
        let mut workers = self.workers(now, limit + 1, &req.worker_id)?;
        if req.topic == "worker" {
            workers = self
                .conn
                .prepare(&format!("SELECT {WORKER_COLUMNS} FROM workers WHERE id=?2"))?
                .query_map(params![now, req.worker_id], worker)?
                .collect::<rusqlite::Result<_>>()?;
            if workers.is_empty() {
                return Err(Error::Rpc(Code::NotFound, "unknown worker"));
            }
        }
        let workers_truncated = workers.len() > limit as usize;
        workers.truncate(limit as usize);
        let workers: Vec<Value> = workers
            .into_iter()
            .map(|w| -> Result<Value> {
                let mut stmt = self.conn.prepare(
                    "SELECT reservation FROM jobs WHERE worker_id=?1 AND state IN (2,3)",
                )?;
                let reservations = stmt
                    .query_map([&w.id], |r| {
                        Ok(optional_message::<mesh_protocol::v1::Reservation>(r, 0)?
                            .unwrap_or_else(resources::legacy_reservation))
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                let cpus = reservations.iter().map(|r| u64::from(r.cpus)).sum::<u64>();
                let memory = reservations
                    .iter()
                    .fold(0u64, |sum, r| sum.saturating_add(r.host_memory_bytes));
                let mut view = worker_view(w, now);
                view["reserved_cpus"] = json!(cpus);
                view["reserved_host_memory_bytes"] = json!(memory);
                Ok(view)
            })
            .collect::<Result<Vec<_>>>()?;
        let jobs = if req.job_id > 0 {
            vec![self.get(now, req.job_id as i64)?]
        } else {
            let filter = if req.topic == "queue" {
                "AND state IN (1,2,3)"
            } else {
                ""
            };
            self.conn.prepare(&format!("SELECT {JOB_COLUMNS} FROM jobs WHERE (?1=0 OR id<?1) {filter} ORDER BY id DESC LIMIT ?2"))?.query_map(params![req.before_job_id,limit+1],job)?.collect::<rusqlite::Result<Vec<_>>>()?
        };
        let jobs_truncated = jobs.len() > limit as usize;
        let jobs: Vec<_> = jobs
            .into_iter()
            .take(limit as usize)
            .map(job_view)
            .collect();
        let (oldest, newest): (Option<u64>, Option<u64>) =
            self.conn
                .query_row("SELECT min(id),max(id) FROM monitor_events", [], |r| {
                    Ok((r.get(0)?, r.get(1)?))
                })?;
        let high_water: u64 = self.conn.query_row(
            "SELECT coalesce((SELECT seq FROM sqlite_sequence WHERE name='monitor_events'),0)",
            [],
            |r| r.get(0),
        )?;
        let order = if req.after_event_id > 0 {
            "ASC"
        } else {
            "DESC"
        };
        let mut stmt=self.conn.prepare(&format!("SELECT id,at_ms,kind,job_id,attempt,execution_id,worker_id,state,reason,duration_ms,failure,exit_code,signal,error FROM monitor_events WHERE id>?1 AND (?2=0 OR job_id=?2) ORDER BY id {order} LIMIT ?3"))?;
        let mut events=stmt.query_map(params![req.after_event_id,req.job_id,limit+1],|r|{
            let job_id=r.get::<_,Option<u64>>(3)?; let execution_id=r.get::<_,Option<String>>(5)?;
            Ok(json!({"id":r.get::<_,u64>(0)?,"at_ms":r.get::<_,u64>(1)?,"kind":r.get::<_,String>(2)?,"job_id":job_id,"attempt":r.get::<_,Option<u32>>(4)?,"execution_id":execution_id,"correlation_id":execution_id.as_ref().filter(|s|!s.is_empty()).cloned().or_else(||job_id.map(|j|format!("job-{j}"))),"worker_id":r.get::<_,Option<String>>(6)?,"state":r.get::<_,Option<i32>>(7)?,"reason":r.get::<_,String>(8)?,"duration_ms":r.get::<_,Option<u64>>(9)?,"failure_class":r.get::<_,Option<i32>>(10)?,"exit_code":r.get::<_,Option<i32>>(11)?,"signal":r.get::<_,Option<i32>>(12)?,"error":r.get::<_,Option<String>>(13)?}))
        })?.collect::<rusqlite::Result<Vec<_>>>()?;
        let events_truncated = events.len() > limit as usize;
        events.truncate(limit as usize);
        if req.after_event_id == 0 {
            events.reverse();
        }
        let queue_jobs = self
            .conn
            .prepare(&format!(
                "SELECT {JOB_COLUMNS} FROM jobs WHERE state IN (1,2,3) ORDER BY id DESC LIMIT ?1"
            ))?
            .query_map([limit + 1], job)?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let queue_truncated = queue_jobs.len() > limit as usize;
        let queue_jobs: Vec<_> = queue_jobs
            .into_iter()
            .take(limit as usize)
            .map(job_view)
            .collect();
        let mut output = json!({"schema_version":1,"sampled_at_ms":now,"jobs_by_state":counts,"total_workers":total_workers,"online_workers":online_workers,"workers":workers,"jobs":jobs,"queue_jobs":queue_jobs,"queue_truncated":queue_truncated,"events":events,"paging":{"workers_truncated":workers_truncated,"jobs_truncated":jobs_truncated,"events_truncated":events_truncated,"oldest_event_id":oldest,"newest_event_id":newest,"event_cursor":high_water,"event_gap":req.after_event_id>0 && (oldest.is_some_and(|id|req.after_event_id<id.saturating_sub(1)) || oldest.is_none() && req.after_event_id<high_water)},"config":config,"workflows":{"available":false,"reason":"workflows execute in local run directories; use monitor workflow --run-dir and --definition"},"benchmark_history":{"available":false,"reason":"no benchmark repository configured; worker calibration is available per worker"},"performance_predictions":{"available":false,"reason":"only recorded scheduler decisions expose estimates; generic native commands have no calibrated workload model"}});
        let mut durations: Vec<u64> = output["jobs"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|j| j["state"] == "succeeded")
            .filter_map(|j| j["result"]["duration_ms"].as_u64())
            .collect();
        durations.sort_unstable();
        output["performance_statistics"] = if durations.is_empty() {
            json!({"available":false,"reason":"no successful durations in this task window"})
        } else {
            json!({"available":true,"scope":"successful tasks in returned bounded window; not cluster-wide benchmark statistics","samples":durations.len(),"minimum_ms":durations[0],"median_ms":durations[durations.len()/2],"p95_ms":durations[(durations.len()*95).div_ceil(100).saturating_sub(1)],"maximum_ms":durations.last()})
        };
        if req.topic == "explain" {
            let job = read_job(&self.conn, req.job_id as i64)?;
            let task = job.task.as_ref().expect("persisted task");
            let tx = self.conn.unchecked_transaction()?;
            let peers = placement_workers(&tx, now)?;
            let mut admission_model = self.energy.clone();
            let candidates:Vec<_>=peers.iter().take(limit as usize).map(|peer|{
                let mut reasons=Vec::new();
                if let Some(p)=task.platform.as_ref(){if !p.os.is_empty()&&p.os!=peer.caps.os{reasons.push("OS mismatch");}
                if !p.arch.is_empty()&&p.arch!=peer.caps.arch{reasons.push("architecture mismatch");}}
                if !peer.recovery&&task.checkpoint.is_some(){reasons.push("worker does not support recovery/checkpoints");}
                if task.resources.is_some()&&peer.caps.capacity.is_none(){reasons.push("legacy worker cannot admit resource requests");}
                if (!task.inputs.is_empty()||!task.outputs.is_empty())&&!peer.caps.cache.as_ref().is_some_and(|c|capacity_fits(c,task)){reasons.push("artifact protocol/capacity does not fit");}
                if resources::reserve(&peer.capacity,&peer.reservations,task.resources.as_ref()).is_none(){reasons.push("CPU, memory, GPU, concurrency, executable, label or exclusivity admission failed");}
                let candidate=peer.energy_candidate(task);
                let admission=admission_model.as_mut().map(|s|s.admission(now.max(0) as u64,&candidate));
                let prediction=self.energy.as_ref().filter(|_|peer.eligible(task)).map(|s|s.predict(now.max(0) as u64,&energy_task_class(task),&candidate));
                json!({"worker_id":peer.id,"compatible_and_available":peer.eligible(task),"rejection_reasons":reasons,"energy_thermal_admission":admission,"prediction":prediction,"note":"hypothetical re-admission against current reservations, using a copy of gate state; recorded decision is authoritative"})
            }).collect();
            let candidates_truncated = peers.len() > limit as usize;
            output["explanation"] = json!({"job_id":job.id,"state":crate::monitor::state_name(job.state),"recorded_reason":job.reason,"recorded_decision":serde_json::from_str::<Value>(&job.reason).ok(),"policy":if self.energy.is_some(){"energy/thermal"}else{"FIFO for independent tasks; compute and transfer estimate for artifact inputs"},"candidates":candidates,"candidates_truncated":candidates_truncated,"worker_filter":"candidate set excludes offline, suspect, draining and removed workers","note":"read-only current eligibility; no hypothetical decision mutates scheduler state"});
        }
        Ok(output)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn query(topic: &str) -> MonitorRequest {
        MonitorRequest {
            topic: topic.into(),
            limit: 200,
            ..Default::default()
        }
    }
    fn task() -> Task {
        Task {
            argv: vec!["/bin/true".into()],
            max_attempts: 1,
            ..Default::default()
        }
    }
    #[test]
    fn durable_bounded_events_report_cursor_gaps_and_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("controller.db");
        let mut store = Store::open(&path).unwrap();
        store
            .configure_monitoring(
                1,
                Config {
                    max_events: 64,
                    log_jobs: 1,
                    retention_ms: 60000,
                },
            )
            .unwrap();
        for n in 2..102 {
            store.submit(n, task(), None).unwrap();
        }
        let v = store
            .monitor(
                102,
                MonitorRequest {
                    after_event_id: 1,
                    ..query("history")
                },
            )
            .unwrap();
        assert_eq!(v["events"].as_array().unwrap().len(), 64);
        assert_eq!(v["paging"]["event_gap"], true);
        assert_eq!(v["jobs_by_state"]["queued"], 100);
        drop(store);
        let mut store = Store::open(&path).unwrap();
        assert_eq!(store.monitoring_config().unwrap().max_events, 64);
        store.maintain(60200).unwrap();
        let gap = store
            .monitor(
                60200,
                MonitorRequest {
                    after_event_id: 1,
                    ..query("history")
                },
            )
            .unwrap();
        assert_eq!(gap["paging"]["event_gap"], true);
        assert_eq!(gap["paging"]["event_cursor"], 100);
        assert!(
            store.monitor(60200, query("history")).unwrap()["events"]
                .as_array()
                .unwrap()
                .is_empty()
        );
    }
    #[test]
    fn live_logs_are_fenced_final_reports_are_idempotent_and_logs_are_pruned() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = Store::open(&dir.path().join("controller.db")).unwrap();
        store
            .configure_monitoring(
                1,
                Config {
                    max_events: 64,
                    log_jobs: 1,
                    retention_ms: 60000,
                },
            )
            .unwrap();
        let session = [1; 16];
        store
            .register(
                2,
                200000,
                "w",
                &session,
                "worker",
                &Capabilities {
                    os: "linux".into(),
                    arch: "x86_64".into(),
                    cpu_parallelism: 1,
                    ..Default::default()
                },
                false,
            )
            .unwrap();
        let first = store.submit(3, task(), None).unwrap().id;
        let assigned = store.acquire(4, "w", &session, None).unwrap().unwrap();
        let update = LiveLogUpdate {
            job_id: first,
            attempt: 1,
            execution_id: assigned.execution_id.clone(),
            logs: Some(JobLogs {
                stdout: b"live".to_vec(),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(
            store
                .publish_logs(5, "w", &[2; 16], update.clone())
                .is_err()
        );
        let mut stale = update.clone();
        stale.execution_id = vec![9; 16];
        assert!(store.publish_logs(5, "w", &session, stale).is_err());
        store
            .publish_logs(5, "w", &session, update.clone())
            .unwrap();
        assert_eq!(
            store.monitored_logs(5, first as i64).unwrap().stdout,
            b"live"
        );
        let report = ReportRequest {
            job_id: first,
            attempt: 1,
            execution_id: assigned.execution_id,
            result: Some(ResultSummary {
                exit_code: Some(0),
                duration_ms: 7,
                ..Default::default()
            }),
            logs: Some(JobLogs {
                stdout: b"final".to_vec(),
                ..Default::default()
            }),
            ..Default::default()
        };
        store.report(6, "w", &session, report.clone()).unwrap();
        let count = store.monitor(7, query("history")).unwrap()["events"]
            .as_array()
            .unwrap()
            .len();
        store.report(7, "w", &session, report).unwrap();
        assert_eq!(
            store.monitor(7, query("history")).unwrap()["events"]
                .as_array()
                .unwrap()
                .len(),
            count
        );
        assert!(store.publish_logs(7, "w", &session, update).is_err());
        assert_eq!(
            store.monitored_logs(7, first as i64).unwrap().stdout,
            b"final"
        );
        let second = store.submit(8, task(), None).unwrap().id;
        let a = store.acquire(9, "w", &session, None).unwrap().unwrap();
        store
            .report(
                10,
                "w",
                &session,
                ReportRequest {
                    job_id: second,
                    attempt: 1,
                    execution_id: a.execution_id,
                    result: Some(ResultSummary {
                        exit_code: Some(0),
                        duration_ms: 2,
                        ..Default::default()
                    }),
                    logs: Some(JobLogs::default()),
                    ..Default::default()
                },
            )
            .unwrap();
        store.maintain(11).unwrap();
        assert!(store.logs(11, first as i64).is_err());
        assert!(store.logs(11, second as i64).is_ok());
        let trace = store
            .monitor(
                11,
                MonitorRequest {
                    job_id: first,
                    ..query("trace")
                },
            )
            .unwrap();
        let events = trace["events"].as_array().unwrap();
        assert_eq!(events.last().unwrap()["duration_ms"], 7);
        assert_eq!(events[1]["at_ms"], 4);
    }
    #[test]
    fn upgrades_v4_and_rejects_future_database() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("old.db");
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch(include_str!("../schema.sql")).unwrap();
        conn.execute_batch(include_str!("../recovery.sql")).unwrap();
        drop(conn);
        let mut store = Store::open(&path).unwrap();
        assert_eq!(
            store.monitor(1, query("status")).unwrap()["schema_version"],
            1
        );
        drop(store);
        let conn = Connection::open(&path).unwrap();
        conn.pragma_update(None, "user_version", 6).unwrap();
        drop(conn);
        assert!(Store::open(&path).is_err());
    }
}
