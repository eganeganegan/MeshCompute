#![cfg(unix)]

use std::{fs, path::Path, process::Command};

use mesh_workflow::{TaskStatus, WorkflowRunState};

fn cli(directory: &Path, arguments: &[&str]) {
    let output = Command::new(env!("CARGO_BIN_EXE_mesh-workflow"))
        .current_dir(directory)
        .args(arguments)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "CLI failed: {}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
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
    assert_eq!(fs::read_to_string(merged).unwrap(), "changed");
    assert_eq!(
        before.tasks["independent"].attempts[0].started_at_ms,
        after.tasks["independent"].attempts[0].started_at_ms
    );
}
