#![cfg(unix)]

use std::{
    fs,
    path::Path,
    process::{Command, Output, Stdio},
    thread,
    time::{Duration, Instant},
};

use mesh_workflow::{TaskStatus, WorkflowRunState};

fn cli(directory: &Path, arguments: &[&str]) {
    let output = command(directory, arguments).output().unwrap();
    assert!(
        output.status.success(),
        "CLI failed: {}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

fn command(directory: &Path, arguments: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_mesh-workflow"));
    command.current_dir(directory).args(arguments);
    command
}

const SUBMIT: &[&str] = &["submit", "workflow.yaml", "--run-dir", "run"];

fn submit_failed(root: &Path) -> Output {
    let output = command(root, SUBMIT).output().unwrap();
    assert!(!output.status.success());
    output
}

fn wait_for(path: &Path) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !path.exists() {
        assert!(Instant::now() < deadline, "timed out waiting for {path:?}");
        thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn scatter_gather_and_partial_resume_through_cli() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path();
    fs::write(root.join("input.txt"), "first").unwrap();
    fs::write(
        root.join("workflow.yaml"),
        r#"
version: "1"
name: cli-test
inputs:
  text: {path: input.txt}
tasks:
  source:
    command: [sh, -c, 'cp "$1" "$2"', _, "${input.data}", "${output.text}"]
    inputs: {data: "workflow:text"}
    outputs: {text: copied.txt}
    scatter: {parameter: run, values: [true, false]}
    when: {parameter: run, equals: true}
  gather:
    command: [sh, -c, 'cat parts/*/copied.txt > "$1"', _, "${output.text}"]
    outputs: {text: merged.txt}
    gather: {task: source, output: text, into: parts}
  independent:
    command: [sh, -c, 'printf untouched > "$1"', _, "${output.text}"]
    outputs: {text: independent.txt}
"#,
    )
    .unwrap();
    cli(root, &["validate", "workflow.yaml"]);
    cli(root, &["visualize", "workflow.yaml", "--format", "mermaid"]);
    let submit = [
        "submit",
        "workflow.yaml",
        "--run-dir",
        "run",
        "--max-parallel",
        "2",
    ];
    cli(root, &submit);
    let run = root.join("run");
    let before = WorkflowRunState::load(&run).unwrap();
    assert_eq!(before.tasks["source[1]"].status, TaskStatus::Skipped);
    let merged = run.join(&before.tasks["gather"].outputs["text"].path);
    assert_eq!(fs::read_to_string(&merged).unwrap(), "first");
    fs::write(root.join("input.txt"), "changed").unwrap();
    cli(root, &submit);
    cli(root, &["inspect", "run"]);
    let after = WorkflowRunState::load(&run).unwrap();
    let new_merged = run.join(&after.tasks["gather"].outputs["text"].path);
    assert_ne!(merged, new_merged);
    assert_eq!(fs::read_to_string(new_merged).unwrap(), "changed");
    assert_eq!(
        before.tasks["independent"].attempts[0].started_at_ms,
        after.tasks["independent"].attempts[0].started_at_ms
    );
}

#[test]
fn successful_exit_cannot_publish_a_failed_attempts_output() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path();
    fs::write(
        root.join("workflow.yaml"),
        r#"
version: "1"
name: isolated-retry
tasks:
  producer:
    command: [sh, -c, 'if [ "$MESH_ATTEMPT" = 1 ]; then echo stale > output; exit 75; fi']
    outputs: {value: output}
    retry: {max_attempts: 2, retry_exit_codes: [75], initial_backoff_ms: 0}
  consumer:
    command: [cat, input]
    inputs: {input: "task:producer:value"}
"#,
    )
    .unwrap();
    let failed = submit_failed(root);
    assert!(failed.stderr.is_empty(), "{:?}", failed.stderr);
    let state = WorkflowRunState::load(&root.join("run")).unwrap();
    let producer = &state.tasks["producer"];
    assert_eq!(producer.status, TaskStatus::Failed);
    assert!(producer.outputs.is_empty());
    assert_eq!(producer.attempts.len(), 2);
    assert_eq!(producer.attempts[0].exit_code, Some(75));
    assert_eq!(producer.attempts[1].exit_code, Some(0));
    assert!(
        producer.attempts[1]
            .error
            .as_ref()
            .unwrap()
            .contains("did not publish")
    );
    assert_eq!(state.tasks["consumer"].status, TaskStatus::Blocked);
}

#[test]
fn retries_restage_original_inputs_and_carry_only_the_checkpoint() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path();
    fs::write(root.join("input.txt"), "original").unwrap();
    fs::write(
        root.join("workflow.yaml"),
        r#"
version: "1"
name: checkpoint-retry
inputs:
  data: {path: input.txt}
tasks:
  produce:
    inputs: {data: "workflow:data"}
    command: [sh, -c, 'echo mutated > data; touch scratch; echo recovered > checkpoint; exit 75']
    outputs: {value: result}
    retry: {max_attempts: 2, retry_exit_codes: [75], initial_backoff_ms: 0}
    checkpoint:
      path: checkpoint
      format: text
      resume_command: [sh, -c, 'test ! -e scratch && test "$(cat data)" = original && cp checkpoint result']
  consume:
    command: [sh, -c, 'test "$(cat data)" = recovered']
    inputs: {data: "task:produce:value"}
"#,
    )
    .unwrap();
    cli(root, SUBMIT);
    let run = root.join("run");
    let state = WorkflowRunState::load(&run).unwrap();
    let produce = &state.tasks["produce"];
    assert_eq!(state.tasks["consume"].status, TaskStatus::Succeeded);
    assert_eq!(produce.attempts.len(), 2);
    assert_eq!(
        fs::read_to_string(run.join(&produce.attempts[0].checkpoint.as_ref().unwrap().path))
            .unwrap(),
        "recovered\n"
    );
}

#[test]
fn resubmission_uses_only_a_verified_checkpoint_with_matching_inputs() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path();
    fs::write(root.join("input.txt"), "original").unwrap();
    fs::write(
        root.join("workflow.yaml"),
        r#"
version: "1"
name: checkpoint-resubmit
inputs:
  data: {path: input.txt}
tasks:
  produce:
    inputs: {data: "workflow:data"}
    command: [sh, -c, 'cat data > checkpoint; touch scratch; exit 75']
    outputs: {value: result}
    checkpoint:
      path: checkpoint
      format: text
      resume_command: [sh, -c, 'test ! -e scratch && cmp data checkpoint && cp checkpoint result']
"#,
    )
    .unwrap();

    let run = root.join("run");
    submit_failed(root);
    let state = WorkflowRunState::load(&run).unwrap();
    let checkpoint = &state.tasks["produce"].attempts[0]
        .checkpoint
        .as_ref()
        .unwrap()
        .path;
    fs::write(run.join(checkpoint), "corrupt").unwrap();
    submit_failed(root);
    let state = WorkflowRunState::load(&run).unwrap();
    assert_eq!(state.tasks["produce"].attempts[0].exit_code, Some(75));

    fs::write(root.join("input.txt"), "changed").unwrap();
    submit_failed(root);
    let state = WorkflowRunState::load(&run).unwrap();
    assert_eq!(state.tasks["produce"].attempts[0].exit_code, Some(75));

    cli(root, SUBMIT);
    let state = WorkflowRunState::load(&run).unwrap();
    assert_eq!(
        fs::read_to_string(run.join(&state.tasks["produce"].outputs["value"].path)).unwrap(),
        "changed"
    );
}

#[test]
fn driver_lock_allows_inspection_and_cancellation_of_the_process_group() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path();
    fs::write(
        root.join("workflow.yaml"),
        r#"
version: "1"
name: concurrent-driver
tasks:
  produce:
    command: [sh, -c, '(sleep 2; touch ../../../../../survived) & touch ../../../../../started; wait']
"#,
    )
    .unwrap();
    let mut driver = command(root, SUBMIT).stdout(Stdio::null()).spawn().unwrap();
    wait_for(&root.join("started"));
    cli(root, &["inspect", "run"]);
    let duplicate = submit_failed(root);
    assert!(String::from_utf8_lossy(&duplicate.stderr).contains("workflow driver lock"));
    cli(root, &["cancel", "run"]);
    assert!(!driver.wait().unwrap().success());
    let state = WorkflowRunState::load(&root.join("run")).unwrap();
    assert_eq!(state.tasks["produce"].status, TaskStatus::Cancelled);
    thread::sleep(Duration::from_secs(2));
    assert!(!root.join("survived").exists());
}

#[test]
fn foreground_interrupt_and_termination_cancel_the_run() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path();
    fs::write(
        root.join("workflow.yaml"),
        r#"
version: "1"
name: foreground-cancellation
tasks:
  produce:
    command: [sh, -c, 'touch ../../../../../started; exec sleep 5']
"#,
    )
    .unwrap();
    for signal in [libc::SIGINT, libc::SIGTERM] {
        let mut driver = command(root, SUBMIT).stdout(Stdio::null()).spawn().unwrap();
        wait_for(&root.join("started"));
        // SAFETY: the child remains unreaped and its PID identifies the workflow CLI.
        assert_eq!(unsafe { libc::kill(driver.id() as libc::pid_t, signal) }, 0);
        assert_eq!(driver.wait().unwrap().code(), Some(1));
        let state = WorkflowRunState::load(&root.join("run")).unwrap();
        assert_eq!(state.tasks["produce"].status, TaskStatus::Cancelled);
        fs::remove_file(root.join("started")).unwrap();
    }
}

#[test]
fn recovery_reads_a_committed_output_from_a_legacy_run() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path();
    fs::write(
        root.join("workflow.yaml"),
        r#"
version: "1"
name: legacy-recovery
tasks:
  producer:
    command: [sh, -c, 'echo value > result']
    outputs: {value: result}
  consumer:
    command: [cp, input, result]
    inputs: {input: "task:producer:value"}
    outputs: {value: result}
"#,
    )
    .unwrap();
    cli(root, SUBMIT);
    let run = root.join("run");
    let mut state = WorkflowRunState::load(&run).unwrap();
    let producer = state.tasks.get_mut("producer").unwrap();
    let output = producer.outputs.get_mut("value").unwrap();
    let original = run.join(&output.path);
    let legacy_path = "tasks/producer/work/result";
    fs::create_dir(run.join("tasks/producer/work")).unwrap();
    fs::rename(original, run.join(legacy_path)).unwrap();
    output.path = legacy_path.into();
    let previous_start = producer.attempts[0].started_at_ms;
    fs::remove_file(run.join(&state.tasks["consumer"].outputs["value"].path)).unwrap();
    state.save(&run).unwrap();

    cli(root, SUBMIT);
    let restored = WorkflowRunState::load(&run).unwrap();
    assert_eq!(
        restored.tasks["producer"].attempts[0].started_at_ms,
        previous_start
    );
    assert_eq!(
        restored.tasks["producer"].outputs["value"].path,
        legacy_path
    );
    assert_eq!(
        fs::read_to_string(run.join(&restored.tasks["consumer"].outputs["value"].path)).unwrap(),
        "value\n"
    );
}

#[test]
fn a_killed_driver_leaves_no_output_for_a_restarted_task_to_publish() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path();
    fs::write(
        root.join("workflow.yaml"),
        r#"
version: "1"
name: interrupted-driver
tasks:
  producer:
    command: [sh, -c, 'if [ ! -e ../../../../../started ]; then echo stale > result; touch ../../../../../started; i=0; while [ ! -e ../../../../../release ] && [ "$i" -lt 200 ]; do sleep 0.05; i=$((i+1)); done; touch ../../../../../finished; fi']
    outputs: {value: result}
"#,
    )
    .unwrap();
    let mut driver = command(root, SUBMIT).stdout(Stdio::null()).spawn().unwrap();
    wait_for(&root.join("started"));
    driver.kill().unwrap();
    driver.wait().unwrap();

    let failure = submit_failed(root);
    fs::write(root.join("release"), "").unwrap();
    wait_for(&root.join("finished"));
    assert!(failure.stderr.is_empty(), "{:?}", failure.stderr);
    let state = WorkflowRunState::load(&root.join("run")).unwrap();
    let producer = &state.tasks["producer"];
    assert_eq!(producer.status, TaskStatus::Failed);
    assert!(producer.outputs.is_empty());
}
