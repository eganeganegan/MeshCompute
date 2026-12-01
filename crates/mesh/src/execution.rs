use std::{
    io,
    os::unix::process::ExitStatusExt,
    path::PathBuf,
    process::{ExitStatus, Stdio},
    time::{Duration, SystemTime},
};

use mesh_protocol::v1::{AssignedTask, FailureClass, JobLogs, ReportRequest, ResultSummary};
use tokio::{
    io::{AsyncRead, AsyncReadExt},
    process::Command,
    sync::watch,
    time::{Instant, timeout},
};

use crate::{MAX_LOG_BYTES, enforcement::Limits, resources::legacy_reservation};

pub type LiveLogs = std::sync::Arc<std::sync::Mutex<JobLogs>>;

pub async fn execute(
    task: AssignedTask,
    mut lease: watch::Receiver<Option<Deadline>>,
    cgroup_root: Option<PathBuf>,
    working_directory: Option<PathBuf>,
    live: Option<LiveLogs>,
) -> ReportRequest {
    let started = Instant::now();
    let mut result = ResultSummary::default();
    let mut logs = JobLogs::default();
    let reservation = task.reservation.clone().unwrap_or_else(legacy_reservation);
    let limits =
        if task.cancel_requested || lease.borrow().is_none_or(|deadline| deadline.expired()) {
            Ok(None)
        } else {
            Limits::create(cgroup_root, &reservation, task.job_id, task.attempt)
                .await
                .map(Some)
        };
    match limits {
        Err(error) => {
            result.failure = FailureClass::WorkerError as i32;
            result.error = format!("configuring Linux resource limits: {error}");
        }
        Ok(None) => {
            result.failure = FailureClass::Interrupted as i32;
            result.error = "assignment stopped before process start".into();
        }
        Ok(Some(limits)) => {
            let executable = std::path::Path::new(&task.argv[0]);
            let executable = working_directory
                .as_ref()
                .filter(|_| executable.is_relative() && task.argv[0].contains('/'))
                .map_or_else(
                    || executable.to_path_buf(),
                    |directory| directory.join(executable),
                );
            let mut command = Command::new(executable);
            if let Some(directory) = working_directory {
                command.current_dir(directory);
            }
            command
                .args(&task.argv[1..])
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .kill_on_drop(true)
                .process_group(0);
            #[cfg(target_os = "linux")]
            protect_child_on_parent_exit(&mut command);
            command.env_clear();
            command.env("MESH_EXECUTION_ID", hex::encode(&task.execution_id));
            for name in [
                "PATH",
                "HOME",
                "TMPDIR",
                "LANG",
                "LC_ALL",
                "CUDA_VISIBLE_DEVICES",
                "CUDA_DEVICE_ORDER",
                "ROCR_VISIBLE_DEVICES",
                "HIP_VISIBLE_DEVICES",
                "GPU_DEVICE_ORDINAL",
            ] {
                if let Some(value) = std::env::var_os(name) {
                    command.env(name, value);
                }
            }

            command.env("MESH_CPU_SLOTS", reservation.cpus.to_string());
            if reservation.memory_bytes > 0 {
                command.env("MESH_MEMORY_BYTES", reservation.memory_bytes.to_string());
            }
            if let Some(first) = reservation.gpus.first() {
                command
                    .env("MESH_GPU_BACKEND", &first.backend)
                    .env(
                        "MESH_GPU_IDS",
                        reservation
                            .gpus
                            .iter()
                            .map(|gpu| gpu.id.as_str())
                            .collect::<Vec<_>>()
                            .join(","),
                    )
                    .env(
                        "MESH_GPU_SELECTORS",
                        reservation
                            .gpus
                            .iter()
                            .map(|gpu| gpu.selector.as_str())
                            .collect::<Vec<_>>()
                            .join(","),
                    );
                if reservation.gpu_memory_bytes > 0 {
                    command.env(
                        "MESH_GPU_MEMORY_BYTES",
                        reservation.gpu_memory_bytes.to_string(),
                    );
                }
                let visibility = match first.backend.as_str() {
                    "cuda" => Some("CUDA_VISIBLE_DEVICES"),
                    "hip" => Some("HIP_VISIBLE_DEVICES"),
                    _ => None,
                };
                if let Some(visibility) = visibility {
                    command.env(
                        visibility,
                        reservation
                            .gpus
                            .iter()
                            .map(|gpu| gpu.selector.as_str())
                            .collect::<Vec<_>>()
                            .join(","),
                    );
                }
            }

            let child = if lease.borrow().is_none_or(|deadline| deadline.expired()) {
                Err(io::Error::new(
                    io::ErrorKind::Interrupted,
                    "assignment stopped before process start",
                ))
            } else {
                limits.attach(&mut command).and_then(|()| command.spawn())
            };
            match child {
                Err(error) => {
                    result.failure = if error.kind() == io::ErrorKind::Interrupted {
                        FailureClass::Interrupted
                    } else if matches!(
                        error.kind(),
                        io::ErrorKind::NotFound | io::ErrorKind::PermissionDenied
                    ) {
                        FailureClass::ApplicationExit
                    } else {
                        FailureClass::WorkerError
                    } as i32;
                    result.error = format!("starting command: {error}");
                }
                Ok(mut child) => {
                    let mut group = ProcessGroup(child.id());
                    let mut stdout = child.stdout.take().expect("piped stdout");
                    let mut stderr = child.stderr.take().expect("piped stderr");
                    let mut output = Capture::default();
                    let mut errors = Capture::default();
                    let mut io_failed = false;

                    {
                        let drain = async {
                            tokio::join!(
                                capture_live(&mut stdout, &mut output, live.clone(), true),
                                capture_live(&mut stderr, &mut errors, live.clone(), false)
                            )
                        };
                        tokio::pin!(drain);
                        let mut drained = false;
                        let exit = loop {
                            tokio::select! {
                                exit = child.wait() => break exit,
                                () = wait_for_stop(&mut lease) => {
                                    result.failure = FailureClass::Interrupted as i32;
                                    result.error = "assignment stopped by cancellation or lease deadline".into();
                                    group.stop();
                                    limits.kill().await;
                                    break child.wait().await;
                                }
                                (stdout, stderr) = &mut drain, if !drained => {
                                    drained = true;
                                    io_failed = stdout.is_err() || stderr.is_err();
                                }
                            }
                        };

                        group.stop();
                        limits.kill().await;
                        if !drained {
                            match timeout(Duration::from_millis(500), &mut drain).await {
                                Ok((stdout, stderr)) => {
                                    io_failed = stdout.is_err() || stderr.is_err()
                                }
                                Err(_) => io_failed = true,
                            }
                        }
                        record_exit(&mut result, exit);
                    }

                    if io_failed && result.error.is_empty() {
                        result.failure = FailureClass::WorkerError as i32;
                        result.error = "subprocess output capture was incomplete".into();
                    }
                    logs = JobLogs {
                        stdout: output.bytes,
                        stderr: errors.bytes,
                        stdout_truncated: output.truncated || io_failed,
                        stderr_truncated: errors.truncated || io_failed,
                    };
                }
            }
            limits.cleanup().await;
        }
    };

    result.duration_ms = started.elapsed().as_millis().try_into().unwrap_or(u64::MAX);
    ReportRequest {
        credentials: None,
        job_id: task.job_id,
        attempt: task.attempt,
        result: Some(result),
        logs: Some(logs),
        outputs: Vec::new(),
        execution_metadata: None,
        result_manifest: None,
        execution_id: task.execution_id,
    }
}

fn record_exit(result: &mut ResultSummary, exit: io::Result<ExitStatus>) {
    match exit {
        Ok(exit) => {
            result.exit_code = exit.code();
            result.signal = exit.signal();
        }
        Err(error) => result.error = format!("waiting for command: {error}"),
    }
}

struct ProcessGroup(Option<u32>);

impl ProcessGroup {
    fn stop(&mut self) {
        if let Some(pid) = self.0.take().and_then(|pid| i32::try_from(pid).ok()) {
            // SAFETY: The spawned child is the leader of its own Unix process
            // group. A negative ID targets that group, including descendants.
            unsafe { libc::kill(-pid, libc::SIGKILL) };
        }
    }
}

impl Drop for ProcessGroup {
    fn drop(&mut self) {
        self.stop();
    }
}

#[cfg(target_os = "linux")]
fn protect_child_on_parent_exit(command: &mut Command) {
    let parent = std::process::id();
    // SAFETY: the child-side hook uses only direct system calls before exec.
    unsafe {
        command.pre_exec(move || {
            if libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL) != 0 {
                return Err(io::Error::last_os_error());
            }
            if libc::getppid() as u32 != parent {
                return Err(io::Error::from_raw_os_error(libc::ESRCH));
            }
            Ok(())
        });
    }
}

#[derive(Clone, Copy)]
pub(crate) struct Deadline {
    monotonic: Instant,
    wall: SystemTime,
}

impl Deadline {
    pub(crate) fn new(monotonic: Instant, wall: SystemTime, ttl: Duration) -> Self {
        Self {
            monotonic: monotonic + ttl,
            wall: wall + ttl,
        }
    }

    pub(crate) fn expired(self) -> bool {
        Instant::now() >= self.monotonic || SystemTime::now() >= self.wall
    }
}

pub(crate) async fn wait_for_stop(lease: &mut watch::Receiver<Option<Deadline>>) {
    loop {
        let Some(deadline) = *lease.borrow_and_update() else {
            return;
        };
        if deadline.expired() {
            return;
        }
        // The wall-clock check expires leases across sleep on platforms where
        // the monotonic clock pauses during system suspend.
        tokio::select! {
            () = tokio::time::sleep_until(deadline.monotonic.min(Instant::now() + Duration::from_millis(250))) => {},
            changed = lease.changed() => if changed.is_err() { return },
        }
    }
}

#[derive(Default)]
struct Capture {
    bytes: Vec<u8>,
    truncated: bool,
}

#[cfg(test)]
async fn capture(reader: &mut (impl AsyncRead + Unpin), output: &mut Capture) -> io::Result<()> {
    capture_live(reader, output, None, true).await
}

async fn capture_live(
    reader: &mut (impl AsyncRead + Unpin),
    output: &mut Capture,
    live: Option<LiveLogs>,
    stdout: bool,
) -> io::Result<()> {
    let mut buffer = [0; 8192];
    loop {
        let count = reader.read(&mut buffer).await?;
        if count == 0 {
            return Ok(());
        }
        let retained = count.min(MAX_LOG_BYTES - output.bytes.len());
        output.bytes.extend_from_slice(&buffer[..retained]);
        let newly_truncated = !output.truncated && retained < count;
        output.truncated |= retained < count;
        if let Some(logs) = live.as_ref().filter(|_| retained > 0 || newly_truncated) {
            if let Ok(mut logs) = logs.lock() {
                if stdout {
                    logs.stdout.extend_from_slice(&buffer[..retained]);
                    logs.stdout_truncated = output.truncated;
                } else {
                    logs.stderr.extend_from_slice(&buffer[..retained]);
                    logs.stderr_truncated = output.truncated;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_wall_clock_expiry_stops_a_lease_before_the_monotonic_deadline() {
        let deadline = Deadline {
            monotonic: Instant::now() + Duration::from_secs(300),
            wall: SystemTime::now() - Duration::from_secs(1),
        };
        let (_sender, mut lease) = watch::channel(Some(deadline));
        assert!(
            timeout(Duration::from_millis(50), wait_for_stop(&mut lease))
                .await
                .is_ok()
        );
    }

    #[tokio::test]
    async fn drains_output_after_reaching_the_limit() {
        let bytes = vec![42; MAX_LOG_BYTES * 3];
        let mut reader = bytes.as_slice();
        let mut output = Capture::default();
        capture(&mut reader, &mut output).await.unwrap();
        assert_eq!(output.bytes, vec![42; MAX_LOG_BYTES]);
        assert!(output.truncated);
        assert!(reader.is_empty());
    }
}
