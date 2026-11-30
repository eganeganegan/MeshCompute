use serde_json::{Value, json};
use std::{
    net::TcpListener,
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};
struct Children(Vec<Child>);
impl Drop for Children {
    fn drop(&mut self) {
        for c in &mut self.0 {
            let _ = c.kill();
            let _ = c.wait();
        }
    }
}
#[test]
fn numerical_native_process_entrypoint() {
    let dir = tempfile::tempdir().unwrap();
    let ports: Vec<_> = (0..3)
        .map(|_| TcpListener::bind("127.0.0.1:0").unwrap())
        .collect();
    let group = json!({"version":1,"id":"numerics-cli","epoch":"new-epoch","control_address":ports[2].local_addr().unwrap(),"members":(0..2).map(|r|json!({"worker_id":format!("rank-{r}"),"session":"session","data_address":ports[r].local_addr().unwrap(),"domain":format!("host-{r}"),"architecture":std::env::consts::ARCH})).collect::<Vec<_>>()});
    let plan = json!([{"operation":"matmul","size":5,"iterations":1,"warmup":0,"emit_values":true},{"operation":"cg","size":9,"iterations":1,"warmup":0,"emit_values":true},{"operation":"monte-carlo","size":1001,"iterations":1,"warmup":0,"emit_values":true}]);
    std::fs::write(dir.path().join("group.json"), group.to_string()).unwrap();
    std::fs::write(dir.path().join("plan.json"), plan.to_string()).unwrap();
    drop(ports);
    let mut children = Children(vec![]);
    for rank in 0..2 {
        let mut command = Command::new(env!("CARGO_BIN_EXE_mesh-numerics"));
        command
            .args([
                "distributed",
                dir.path().join("group.json").to_str().unwrap(),
                &rank.to_string(),
                dir.path().join("plan.json").to_str().unwrap(),
            ])
            .env("MESH_GROUP_TOKEN", "d".repeat(64))
            .env("MESH_NUMERICS_TIMEOUT_MS", "5000")
            .env("MESH_NUMERICS_MEMORY", "host")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        for variable in [
            "MESH_COLLECTIVE_CA",
            "MESH_COLLECTIVE_CERT",
            "MESH_COLLECTIVE_KEY",
            "MESH_MEMORY_BYTES",
            "MESH_GPU_MEMORY_BYTES",
        ] {
            command.env_remove(variable);
        }
        children.0.push(command.spawn().unwrap());
    }
    let deadline = Instant::now() + Duration::from_secs(15);
    for child in &mut children.0 {
        loop {
            if let Some(status) = child.try_wait().unwrap() {
                assert!(status.success(), "numerical rank failed");
                break;
            }
            assert!(
                Instant::now() < deadline,
                "numerical process did not finish"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
    }
    let output = children.0.remove(0).wait_with_output().unwrap();
    let records: Vec<Value> = String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(|s| serde_json::from_str(s).unwrap())
        .collect();
    assert_eq!(records.len(), 3);
    for record in records {
        let case = serde_json::from_value(record["case"].clone()).unwrap();
        let expected = mesh_numerics::workload::DenseInput::prepare(&case)
            .run(&case)
            .unwrap()
            .0;
        let values: Vec<f64> = serde_json::from_value(record["values"].clone()).unwrap();
        assert_eq!(values.len(), expected.len());
        for (a, b) in values.iter().zip(expected) {
            assert!((a - b).abs() < 1e-8 * (1.0 + b.abs()));
        }
    }
}
#[test]
fn usage_errors_fail_and_help_succeeds() {
    assert!(
        Command::new(env!("CARGO_BIN_EXE_mesh-numerics"))
            .arg("--help")
            .output()
            .unwrap()
            .status
            .success()
    );
    assert!(
        !Command::new(env!("CARGO_BIN_EXE_mesh-numerics"))
            .output()
            .unwrap()
            .status
            .success()
    );
}
