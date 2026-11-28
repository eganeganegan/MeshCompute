use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering},
    },
    thread,
};

use crate::{
    BackendError, BackendKind, BackendResult, ExecutionId, ExecutionResult, PerformanceReport,
};

pub(crate) struct Control {
    pub cancelled: AtomicBool,
    process_group: AtomicU32,
}

impl Control {
    pub fn set_process_group(&self, pid: u32) {
        self.process_group.store(pid, Ordering::Release);
        if self.cancelled.load(Ordering::Acquire) {
            self.stop_process();
        }
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }

    fn stop_process(&self) {
        let pid = self.process_group.load(Ordering::Acquire);
        if let Ok(pid) = i32::try_from(pid)
            && pid > 0
        {
            // SAFETY: Native jobs are spawned as process-group leaders. A
            // negative PID targets that isolated group and its descendants.
            unsafe { libc::kill(-pid, libc::SIGKILL) };
        }
    }
}

struct Record {
    control: Arc<Control>,
    result: Mutex<Option<ExecutionResult>>,
    performance: Mutex<Option<PerformanceReport>>,
}

#[derive(Default)]
pub(crate) struct ExecutionTable {
    next: AtomicU64,
    records: Mutex<BTreeMap<ExecutionId, Arc<Record>>>,
}

impl ExecutionTable {
    pub fn start(
        &self,
        backend: BackendKind,
        implementation_id: String,
        input_bytes: u64,
        operation: impl FnOnce(Arc<Control>) -> BackendResult<(ExecutionResult, Option<u64>)>
        + Send
        + 'static,
    ) -> ExecutionId {
        let id = ExecutionId(self.next.fetch_add(1, Ordering::Relaxed).saturating_add(1));
        let record = Arc::new(Record {
            control: Arc::new(Control {
                cancelled: AtomicBool::new(false),
                process_group: AtomicU32::new(0),
            }),
            result: Mutex::new(None),
            performance: Mutex::new(None),
        });
        self.records
            .lock()
            .expect("execution table")
            .insert(id, record.clone());
        thread::spawn(move || {
            let attempted = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                operation(record.control.clone())
            }));
            let (result, operations) = match attempted {
                Ok(Ok(value)) => value,
                Ok(Err(error)) => (
                    ExecutionResult {
                        state: crate::ExecutionState::Failed,
                        output: Vec::new(),
                        stdout: Vec::new(),
                        stderr: Vec::new(),
                        exit_code: None,
                        error: Some(error.to_string()),
                        duration: std::time::Duration::ZERO,
                        peak_memory_bytes: None,
                    },
                    None,
                ),
                Err(_) => (
                    ExecutionResult {
                        state: crate::ExecutionState::Failed,
                        output: Vec::new(),
                        stdout: Vec::new(),
                        stderr: Vec::new(),
                        exit_code: None,
                        error: Some("backend execution thread panicked".into()),
                        duration: std::time::Duration::ZERO,
                        peak_memory_bytes: None,
                    },
                    None,
                ),
            };
            let performance = PerformanceReport {
                backend,
                implementation_id,
                duration: result.duration,
                input_bytes,
                output_bytes: result.output.len() as u64,
                operations,
                device_id: None,
                counters: BTreeMap::new(),
            };
            *record.performance.lock().expect("performance") = Some(performance);
            *record.result.lock().expect("result") = Some(result);
        });
        id
    }

    pub fn cancel(&self, id: ExecutionId) -> BackendResult<()> {
        let record = self.record(id)?;
        record.control.cancelled.store(true, Ordering::Release);
        record.control.stop_process();
        Ok(())
    }

    pub fn collect(&self, id: ExecutionId) -> BackendResult<ExecutionResult> {
        self.record(id)?
            .result
            .lock()
            .expect("result")
            .clone()
            .ok_or(BackendError::StillRunning)
    }

    pub fn performance(&self, id: ExecutionId) -> BackendResult<PerformanceReport> {
        self.record(id)?
            .performance
            .lock()
            .expect("performance")
            .clone()
            .ok_or(BackendError::StillRunning)
    }

    fn record(&self, id: ExecutionId) -> BackendResult<Arc<Record>> {
        self.records
            .lock()
            .expect("execution table")
            .get(&id)
            .cloned()
            .ok_or(BackendError::UnknownExecution(id))
    }
}
