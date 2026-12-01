use serde_json::{Value, json};
use std::{
    net::TcpListener,
    process::{Child, Command},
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
            .stdout(std::fs::File::create(dir.path().join(format!("rank-{rank}.stdout"))).unwrap())
            .stderr(std::fs::File::create(dir.path().join(format!("rank-{rank}.stderr"))).unwrap());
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
    let records: Vec<Value> = std::fs::read_to_string(dir.path().join("rank-0.stdout"))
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

#[test]
fn serial_solver_reports_stored_iterate_true_residual() {
    use mesh_numerics::{
        Precision, serial,
        workload::{Case, DenseInput},
    };
    for operation in ["cg", "jacobi"] {
        for precision in ["f32", "mixed"] {
            let case: Case = serde_json::from_value(json!({"operation":operation,"size":9,"precision":precision,"solver":{"rtol":1e-10,"max_iterations":40}})).unwrap();
            let (x, details) = DenseInput::prepare(&case).run(&case).unwrap();
            let p = case.precision;
            let a: Vec<_> = (0usize..81)
                .map(|i| {
                    let (r, c) = (i / 9, i % 9);
                    p.store(if r == c {
                        4.0 + (r % 7) as f64 * 0.01
                    } else if r.abs_diff(c) == 1 {
                        -1.0
                    } else {
                        0.0
                    })
                })
                .collect();
            let b: Vec<_> = (0..9)
                .map(|i| p.store(((i * 11 + 3) % 97) as f64 / 97.0 - 0.5))
                .collect();
            let ax = serial::matvec(&a, &x, 9, Precision::F64).unwrap();
            let residual: Vec<_> = b.iter().zip(ax).map(|(b, a)| b - a).collect();
            let norm = serial::dot(&residual, &residual, Precision::F64)
                .unwrap()
                .sqrt();
            let history = details["residual_norms"].as_array().unwrap();
            assert!((norm - history.last().unwrap().as_f64().unwrap()).abs() < 1e-15);
            if details["status"] == "converged" {
                assert!(norm <= 1e-10 * serial::dot(&b, &b, Precision::F64).unwrap().sqrt());
            }
        }
    }
}
