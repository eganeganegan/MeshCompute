use std::{env::consts, process::Command};

use serde_json::Value;

fn worker() -> Command {
    Command::new(env!("CARGO_BIN_EXE_mesh-worker"))
}

#[test]
fn inspect_reports_local_hardware_as_one_json_record() {
    let output = worker().arg("inspect").output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(output.stderr.is_empty());
    let stdout = std::str::from_utf8(&output.stdout).unwrap();
    assert_eq!(stdout.lines().count(), 1);
    assert!(stdout.ends_with('\n'));

    let report: Value = serde_json::from_str(stdout).unwrap();
    assert_eq!(report["schema_version"].as_u64(), Some(1));
    assert_eq!(report["arch"].as_str(), Some(consts::ARCH));
    assert_eq!(report["os"].as_str(), Some(consts::OS));
    assert!(
        report["cpu_parallelism"]
            .as_u64()
            .is_some_and(|cpus| cpus > 0)
    );
    let memory = report.get("system_memory_bytes").unwrap();
    assert!(memory.is_null() || memory.as_u64().is_some_and(|bytes| bytes > 0));
}

#[test]
fn usage_errors_are_reported_on_stderr() {
    for args in [&[][..], &["unknown"][..], &["inspect", "--unexpected"][..]] {
        let output = worker().args(args).output().unwrap();
        assert_eq!(output.status.code(), Some(2));
        assert!(output.stdout.is_empty());
        assert!(String::from_utf8_lossy(&output.stderr).contains("Usage: mesh-worker inspect"));
    }
}

#[test]
fn help_and_version_are_printed_on_stdout() {
    for args in [&["--help"][..], &["inspect", "--help"][..]] {
        let output = worker().args(args).output().unwrap();
        assert!(output.status.success());
        assert!(output.stderr.is_empty());
        assert!(String::from_utf8_lossy(&output.stdout).contains("Usage: mesh-worker inspect"));
    }

    let output = worker().arg("--version").output().unwrap();
    assert!(output.status.success());
    assert!(output.stderr.is_empty());
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        concat!("mesh-worker ", env!("CARGO_PKG_VERSION"), "\n")
    );
}
