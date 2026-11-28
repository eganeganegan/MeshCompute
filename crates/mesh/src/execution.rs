use std::{
    io,
    os::unix::process::ExitStatusExt,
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

use crate::MAX_LOG_BYTES;

pub async fn execute(
    task: AssignedTask,
    mut lease: watch::Receiver<Option<Instant>>,
) -> ReportRequest {
    let started = Instant::now();
    let mut result = ResultSummary::default();
    let mut logs = JobLogs::default();
    if task.cancel_requested || lease.borrow().is_none_or(|deadline| deadline <= started) {
        result.error = "assignment stopped before process start".into();
    } else {
        let mut command = Command::new(&task.argv[0]);
        command
            .args(&task.argv[1..])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .process_group(0);
        command.env_clear();
        for name in ["PATH", "HOME", "TMPDIR", "LANG", "LC_ALL"] {
            if let Some(value) = std::env::var_os(name) {
                command.env(name, value);
            }
        }

        match command.spawn() {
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
                                break child.wait().await;
                            }
                            (stdout, stderr) = &mut drain, if !drained => {
                                drained = true;
                                io_failed = stdout.is_err() || stderr.is_err();
                            }
                        }
                    };

                    group.stop();
                    if !drained {
                        match timeout(Duration::from_millis(500), &mut drain).await {
                            Ok((stdout, stderr)) => io_failed = stdout.is_err() || stderr.is_err(),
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
    };

    result.duration_ms = started.elapsed().as_millis().try_into().unwrap_or(u64::MAX);
    ReportRequest {
        credentials: None,
        job_id: task.job_id,
        attempt: task.attempt,
        result: Some(result),
        logs: Some(logs),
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

async fn wait_for_stop(lease: &mut watch::Receiver<Option<Instant>>) {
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
