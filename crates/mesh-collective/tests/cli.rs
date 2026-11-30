use serde_json::json;
use std::{
    io::{BufRead, BufReader},
    net::TcpListener,
    process::{Child, Command, Stdio},
    sync::mpsc,
    time::{Duration, Instant},
};
fn children(iterations: usize) -> (tempfile::TempDir, Vec<Child>) {
    let tmp = tempfile::tempdir().unwrap();
    let ports: Vec<_> = (0..3)
        .map(|_| TcpListener::bind("127.0.0.1:0").unwrap())
        .collect();
    let group = json!({"version":1,"id":"cli-test","epoch":"new-attempt","control_address":ports[2].local_addr().unwrap(),"members":(0..2).map(|rank|json!({"worker_id":format!("worker-{rank}"),"session":"test-session","data_address":ports[rank].local_addr().unwrap(),"domain":format!("domain-{rank}"),"architecture":std::env::consts::ARCH})).collect::<Vec<_>>()});
    let plan = json!([{"operation":{"operation":"barrier"},"elements":0,"iterations":1,"warmup":0},{"operation":{"operation":"all-reduce","reduction":"sum","algorithm":"ring"},"elements":8192,"iterations":iterations,"warmup":0}]);
    std::fs::write(tmp.path().join("group.json"), group.to_string()).unwrap();
    std::fs::write(tmp.path().join("plan.json"), plan.to_string()).unwrap();
    drop(ports);
    let children = (0..2)
        .map(|rank| {
            Command::new(env!("CARGO_BIN_EXE_mesh-collective"))
                .arg(tmp.path().join("group.json"))
                .arg(rank.to_string())
                .arg(tmp.path().join("plan.json"))
                .env("MESH_GROUP_TOKEN", "0".repeat(64))
                .env("MESH_COLLECTIVE_TIMEOUT_MS", "3000")
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap()
        })
        .collect();
    (tmp, children)
}
fn wait(child: &mut Child) -> std::process::ExitStatus {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            return status;
        }
        if Instant::now() > deadline {
            child.kill().unwrap();
            panic!("collective process failed to terminate");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}
#[test]
fn native_process_entrypoint_and_participant_kill() {
    let (_tmp, mut processes) = children(2);
    for child in &mut processes {
        assert!(wait(child).success());
    }
    for child in processes {
        let output = child.wait_with_output().unwrap();
        let lines: Vec<serde_json::Value> = String::from_utf8(output.stdout)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(lines.len(), 2);
        assert!(lines.iter().all(|line| line["correct"] == true));
    }
    let (_tmp, mut processes) = children(1000);
    let (tx, rx) = mpsc::channel();
    for child in &mut processes {
        let stdout = child.stdout.take().unwrap();
        let tx = tx.clone();
        std::thread::spawn(move || {
            let mut reader = BufReader::new(stdout);
            let mut first = String::new();
            reader.read_line(&mut first).unwrap();
            tx.send(first).unwrap();
        });
    }
    for _ in 0..2 {
        assert!(
            rx.recv_timeout(Duration::from_secs(10))
                .unwrap()
                .contains("correct")
        );
    }
    processes[1].kill().unwrap();
    let _ = processes[1].wait();
    assert!(!wait(&mut processes[0]).success());
}
#[test]
fn help_and_invalid_arguments() {
    assert!(
        Command::new(env!("CARGO_BIN_EXE_mesh-collective"))
            .arg("--help")
            .output()
            .unwrap()
            .status
            .success()
    );
    assert!(
        !Command::new(env!("CARGO_BIN_EXE_mesh-collective"))
            .output()
            .unwrap()
            .status
            .success()
    );
}
