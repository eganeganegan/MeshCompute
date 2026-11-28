use std::{
    io,
    os::unix::process::ExitStatusExt,
    path::PathBuf,
    process::{ExitStatus, Stdio},
    time::Duration,
};

use mesh_protocol::v1::{AssignedTask, JobLogs, ReportRequest, ResultSummary};
use tokio::{
    io::{AsyncRead, AsyncReadExt},
    process::Command,
    sync::watch,
    time::{Instant, timeout},
};

use crate::{MAX_LOG_BYTES, enforcement::Limits, resources::legacy_reservation};

pub async fn execute(
    task: AssignedTask,
    mut lease: watch::Receiver<Option<Instant>>,
    cgroup_root: Option<PathBuf>,
    working_directory: Option<PathBuf>,
) -> ReportRequest {
    let started = Instant::now();
    let mut result = ResultSummary::default();
    let mut logs = JobLogs::default();
    let reservation = task.reservation.clone().unwrap_or_else(legacy_reservation);
    let limits =
        if task.cancel_requested || lease.borrow().is_none_or(|deadline| deadline <= started) {
            Ok(None)
        } else {
            Limits::create(cgroup_root, &reservation, task.job_id, task.attempt)
                .await
                .map(Some)
        };
    match limits {
        Err(error) => result.error = format!("configuring Linux resource limits: {error}"),
        Ok(None) => result.error = "assignment stopped before process start".into(),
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
            command.env_clear();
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

            let child = if lease
                .borrow()
                .is_none_or(|deadline| deadline <= Instant::now())
            {
                Err(io::Error::new(
                    io::ErrorKind::Interrupted,
                    "assignment stopped before process start",
                ))
            } else {
                limits.attach(&mut command).and_then(|()| command.spawn())
            };
            match child {
                Err(error) => result.error = format!("starting command: {error}"),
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
                                capture(&mut stdout, &mut output),
                                capture(&mut stderr, &mut errors)
                            )
                        };
                        tokio::pin!(drain);
                        let mut drained = false;
                        let exit = loop {
                            tokio::select! {
                                exit = child.wait() => break exit,
                                () = wait_for_stop(&mut lease) => {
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

pub(crate) async fn wait_for_stop(lease: &mut watch::Receiver<Option<Instant>>) {
    loop {
        let Some(deadline) = *lease.borrow_and_update() else {
            return;
        };
        tokio::select! {
            () = tokio::time::sleep_until(deadline) => return,
            changed = lease.changed() => if changed.is_err() { return },
        }
    }
}

#[derive(Default)]
struct Capture {
    bytes: Vec<u8>,
    truncated: bool,
}

async fn capture(reader: &mut (impl AsyncRead + Unpin), output: &mut Capture) -> io::Result<()> {
    let mut buffer = [0; 8192];
    loop {
        let count = reader.read(&mut buffer).await?;
        if count == 0 {
            return Ok(());
        }
        let retained = count.min(MAX_LOG_BYTES - output.bytes.len());
        output.bytes.extend_from_slice(&buffer[..retained]);
        output.truncated |= retained < count;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
