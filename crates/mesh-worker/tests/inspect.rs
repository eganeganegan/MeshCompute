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

#[test]
fn telemetry_stream_has_provenance_and_counter_warmup() {
    let output = worker()
        .args(["telemetry", "--interval-ms", "100", "--samples", "2"])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let records: Vec<Value> = String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(|s| serde_json::from_str(s).unwrap())
        .collect();
    assert_eq!(records.len(), 2);
    assert_eq!(records[0]["cpu_utilization_percent"]["kind"], "unavailable");
    assert!(records[1]["interval_ms"].as_u64().unwrap() >= 100);
    for record in records {
        assert_eq!(record["schema_version"], 1);
        for key in [
            "cpu_utilization_percent",
            "gpu_utilization_percent",
            "cpu_frequency_mhz",
            "thermal_state",
            "battery_percent",
            "battery_state",
            "power_source",
            "power_watts",
            "memory_pressure_percent",
        ] {
            assert!(record[key]["kind"].is_string());
            assert!(record[key]["note"].is_string());
        }
    }
}
#[test]
fn telemetry_rejects_unbounded_or_duplicate_options() {
    for args in [
        vec!["telemetry", "--samples", "0"],
        vec!["telemetry", "--interval-ms", "0"],
        vec!["telemetry", "--samples", "1", "--samples", "1"],
    ] {
        assert_eq!(worker().args(args).output().unwrap().status.code(), Some(2));
    }
}
