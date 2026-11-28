use std::{
    fs,
    io::{BufRead, BufReader},
    path::PathBuf,
    process::{Child, Command, Output, Stdio},
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};

use serde_json::Value;

const BIN: &str = env!("CARGO_BIN_EXE_mesh");
const OPERATOR: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
const WORKER: &str = "abcdefabcdefabcdefabcdefabcdefabcdefabcdefabcdefabcdefabcdefabcd";

#[test]
fn lazily_submits_job_arrays_and_collects_retry_results() {
    let mut cluster = Cluster::new();
    cluster.worker("array");
    cluster.wait_for_nodes(1);
    let inputs: Vec<_> = (0..3)
        .map(|index| {
            let path = cluster.dir.join(format!("input-{index}.dat"));
            fs::write(&path, index.to_string()).unwrap();
            path
        })
        .collect();
    let mut command = cluster.command();
    command.args(["submit", "--array"]);
    for input in &inputs {
        command.arg(input);
    }
    let output = command
        .args([
            "--array-concurrency",
            "2",
            "--array-queue",
            "2",
            "--attempts",
            "2",
            "--",
            "/bin/sh",
            "-c",
            "if test ! -e \"$1.retry\"; then touch \"$1.retry\"; exit 1; fi",
            "sh",
            "{input}",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let result: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(result["array"]["total"], 3);
    assert_eq!(result["array"]["succeeded"], 3);
    assert_eq!(result["array"]["failed"], 0);
    assert_eq!(result["array"]["retries"], 3);
    for task in result["tasks"].as_array().unwrap() {
        assert_eq!(task["attempts"], 2);
        assert_eq!(task["jobs"].as_array().unwrap().len(), 2);
        assert_eq!(task["jobs"][0]["state"], "failed");
        assert_eq!(task["jobs"][1]["state"], "succeeded");
    }
}

#[test]
fn distributes_concurrent_submissions_and_captures_results() {
    let mut cluster = Cluster::new();
    cluster.worker("first");
    cluster.worker("second");
    cluster.wait_for_nodes(2);

    let ids: Vec<_> = thread::scope(|scope| {
        let cluster = &cluster;
        let handles: Vec<_> = (0..6)
            .map(|index| {
                scope.spawn(move || {
                    cluster.submit(&[
                        "/bin/sh",
                        "-c",
                        "printf %s \"$1\"; sleep 1",
                        "sh",
                        &index.to_string(),
                    ])
                })
            })
            .collect();
        handles
            .into_iter()
            .map(|handle| handle.join().unwrap())
            .collect()
    });
    let mut worker_ids = std::collections::HashSet::new();
    for (index, id) in ids.into_iter().enumerate() {
        let job = cluster.wait_for_job(id, "succeeded");
        assert_eq!(job["result"]["exit_code"], 0);
        assert!(job["result"]["duration_ms"].as_u64().unwrap() >= 500);
        worker_ids.insert(job["worker_id"].as_str().unwrap().to_owned());
        assert_eq!(cluster.logs(id).stdout, index.to_string().as_bytes());
    }
    assert_eq!(worker_ids.len(), 2);

    let failed = cluster.submit(&["/bin/sh", "-c", "printf failure >&2; exit 23"]);
    let job = cluster.wait_for_job(failed, "failed");
    assert_eq!(job["result"]["exit_code"], 23);
    assert_eq!(cluster.logs(failed).stderr, b"failure");

    let missing = cluster.submit(&["/mesh-does-not-exist"]);
    assert!(
        cluster.wait_for_job(missing, "failed")["result"]["error"]
            .as_str()
            .unwrap()
            .contains("starting command")
    );

    let noisy = cluster.submit(&[
        "/bin/sh",
        "-c",
        "head -c 100000 /dev/zero; head -c 100000 /dev/zero >&2",
    ]);
    cluster.wait_for_job(noisy, "succeeded");
    let logs = cluster.logs(noisy);
    assert_eq!(logs.stdout.len(), 65536);
    assert_eq!(&logs.stderr[..65536], vec![0; 65536]);
    assert!(
        std::str::from_utf8(&logs.stderr[65536..])
            .unwrap()
            .contains("output truncated")
    );
}

#[test]
fn cancels_subprocess_groups_and_rejects_invalid_requests() {
    let mut cluster = Cluster::new();
    let queued = cluster.submit(&["echo", "queued"]);
    let response = cluster.json(&["cancel", &queued.to_string()]);
    assert_eq!(response["state"], "cancelled");
    assert_eq!(response["attempt"], 0);

    cluster.worker("cancellation");
    cluster.wait_for_nodes(1);
    let sentinel = cluster.dir.join("descendant-ran");
    let job = cluster.submit(&[
        "/bin/sh",
        "-c",
        "printf started; (sleep 4; printf orphan > \"$1\") & wait",
        "sh",
        sentinel.to_str().unwrap(),
    ]);
    cluster.wait_for_job(job, "running");
    let cancel = cluster.json(&["cancel", &job.to_string()]);
    assert!(matches!(
        cancel["state"].as_str(),
        Some("cancelling" | "cancelled")
    ));
    cluster.wait_for_job(job, "cancelled");
    thread::sleep(Duration::from_millis(4200));
    assert!(!sentinel.exists());

    let invalid_id = cluster.command().args(["inspect", "0"]).output().unwrap();
    assert!(!invalid_id.status.success());
    assert!(String::from_utf8_lossy(&invalid_id.stderr).contains("invalid job ID"));
    let bad_task = cluster
        .command()
        .args(["submit", "--attempts", "0", "--", "echo"])
        .output()
        .unwrap();
    assert!(!bad_task.status.success());
    assert!(String::from_utf8_lossy(&bad_task.stderr).contains("invalid task"));
    let unauthorized = cluster
        .command()
        .env("MESH_OPERATOR_TOKEN", WORKER)
        .arg("jobs")
        .output()
        .unwrap();
    assert!(!unauthorized.status.success());
    assert!(String::from_utf8_lossy(&unauthorized.stderr).contains("invalid role token"));

    let pinned = cluster.json(&[
        "submit",
        "--os",
        "unavailable_os",
        "--arch",
        "unavailable_arch",
        "--",
        "echo",
    ]);
    let queued = pinned["id"].as_u64().unwrap();
    let probe = cluster.submit(&["echo", "compatible"]);
    cluster.wait_for_job(probe, "succeeded");
    assert_eq!(
        cluster.json(&["inspect", &queued.to_string()])["state"],
        "queued"
    );
}

#[test]
fn keeps_jobs_and_accepts_reconnecting_workers_after_restart() {
    let mut cluster = Cluster::new();
    let key = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    let request = [
        "submit",
        "--request-id",
        key,
        "--",
        "/bin/echo",
        "persisted",
    ];
    let queued = cluster.json(&request)["id"].as_u64().unwrap();
    cluster.restart();
    assert_eq!(cluster.json(&request)["id"], queued);
    assert_eq!(
        cluster.json(&["inspect", &queued.to_string()])["state"],
        "queued"
    );

    let conflict = cluster
        .command()
        .args(["submit", "--request-id", key, "--", "different"])
        .output()
        .unwrap();
    assert!(!conflict.status.success());
    assert!(String::from_utf8_lossy(&conflict.stderr).contains("different task"));

    cluster.worker("restart");
    cluster.wait_for_job(queued, "succeeded");
    cluster.restart();
    assert_eq!(
        cluster.json(&["inspect", &queued.to_string()])["state"],
        "succeeded"
    );
    assert_eq!(cluster.logs(queued).stdout, b"persisted\n");
    let second = cluster.submit(&["/bin/sh", "-c", "sleep 2; printf another"]);
    let running = cluster.wait_for_job(second, "running");
    cluster.restart();
    let finished = cluster.wait_for_job(second, "succeeded");
    assert_eq!(running["worker_id"], finished["worker_id"]);
    assert_eq!(finished["attempt"], 1);
    assert_eq!(cluster.logs(second).stdout, b"another");
}

#[test]
fn expires_disconnected_workers_and_fences_lost_assignments() {
    let mut cluster = Cluster::new();
    cluster.worker("lost");
    cluster.wait_for_nodes(1);
    let lost = cluster.submit(&["/bin/sh", "-c", "sleep 1"]);
    cluster.wait_for_job(lost, "running");
    cluster.workers.pop().unwrap().stop();
    let job = cluster.wait_for_job(lost, "lost");
    assert_eq!(job["attempt"], 1);
    assert!(job["result"].is_null());
    cluster.wait_for_nodes(0);

    cluster.worker("retry-source");
    cluster.wait_for_nodes(1);
    let retry = cluster.json(&[
        "submit",
        "--attempts",
        "2",
        "--",
        "/bin/sh",
        "-c",
        "sleep 1",
    ])["id"]
        .as_u64()
        .unwrap();
    let first = cluster.wait_for_job(retry, "running");
    cluster.workers.pop().unwrap().stop();
    cluster.worker("retry-destination");
    let second = cluster.wait_for_job(retry, "succeeded");
    assert_eq!(second["attempt"], 2);
    assert_ne!(first["worker_id"], second["worker_id"]);
}

#[test]
fn registers_calibration_and_schedules_compatible_jobs_in_parallel() {
    if thread::available_parallelism().unwrap().get() < 2 {
        return;
    }
    let mut cluster = Cluster::new();
    cluster.worker_with_options(
        "resource-worker",
        &[
            "--cpu-slots",
            "2",
            "--max-concurrency",
            "2",
            "--benchmark",
            "--labels",
            "lab",
            "--exclusive",
            "microscope",
            "--probe-executables",
            "sh",
        ],
    );
    cluster.wait_for_nodes(1);
    let nodes = cluster.json(&["nodes"]);
    let caps = &nodes[0]["capabilities"];
    assert_eq!(caps["capacity"]["max_concurrency"], 2);
    assert!(caps["hardware"]["cpu_parallelism"].as_u64().unwrap() >= 2);
    assert!(
        caps["calibration"]["network_echo_bytes_per_second"]
            .as_f64()
            .unwrap()
            > 0.0
    );
    let arch = if std::env::consts::ARCH == "aarch64" {
        "arm64"
    } else {
        std::env::consts::ARCH
    };

    let first = cluster.json(&[
        "submit",
        "--arch",
        arch,
        "--requires",
        "sh",
        "--labels",
        "lab",
        "--exclusive",
        "microscope",
        "--",
        "/bin/sh",
        "-c",
        "sleep 3",
    ]);
    let first_id = first["id"].as_u64().unwrap();
    cluster.wait_for_job(first_id, "running");
    let blocked_id = cluster.json(&[
        "submit",
        "--exclusive",
        "microscope",
        "--",
        "/bin/echo",
        "exclusive",
    ])["id"]
        .as_u64()
        .unwrap();
    let parallel_id = cluster.submit(&["/bin/sh", "-c", r#"sleep 2; printf %s "$MESH_CPU_SLOTS""#]);
    let running = cluster.wait_for_job(parallel_id, "running");
    assert_eq!(
        running["worker_id"],
        cluster.json(&["inspect", &first_id.to_string()])["worker_id"]
    );
    assert_eq!(
        cluster.json(&["inspect", &blocked_id.to_string()])["state"],
        "queued"
    );
    cluster.wait_for_job(parallel_id, "succeeded");
    assert_eq!(cluster.logs(parallel_id).stdout, b"1");
    cluster.wait_for_job(blocked_id, "succeeded");
}

struct Cluster {
    controller: Option<Process>,
    workers: Vec<Process>,
    dir: PathBuf,
    url: String,
}

impl Cluster {
    fn new() -> Self {
        let mut suffix = [0; 12];
        getrandom::fill(&mut suffix).unwrap();
        let dir = std::env::temp_dir().join(format!("mesh-test-{}", hex::encode(suffix)));
        fs::create_dir(&dir).unwrap();
        let mut cluster = Self {
            controller: None,
            workers: Vec::new(),
            dir,
            url: String::new(),
        };
        cluster.start_controller("127.0.0.1:0");
        cluster
    }

    fn start_controller(&mut self, address: &str) {
        let mut child = Command::new(BIN)
            .current_dir(&self.dir)
            .env("MESH_OPERATOR_TOKEN", OPERATOR)
            .env("MESH_WORKER_TOKEN", WORKER)
            .args([
                "controller",
                "start",
                "--listen",
                address,
                "--lease-secs",
                "4",
            ])
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let stdout = child.stdout.take().unwrap();
        self.controller = Some(Process(child));
        let (sender, receiver) = mpsc::channel();
        thread::spawn(move || {
            let _ = sender.send(BufReader::new(stdout).lines().next());
        });
        let line = receiver
            .recv_timeout(Duration::from_secs(10))
            .expect("controller did not start");
        self.url = line.expect("controller exited before binding").unwrap();
        assert!(self.url.starts_with("http://127.0.0.1:"));
    }

    fn restart(&mut self) {
        self.controller.take().unwrap().stop();
        let address = self.url.strip_prefix("http://").unwrap().to_owned();
        self.start_controller(&address);
    }

    fn worker(&mut self, name: &str) {
        self.worker_with_options(name, &[]);
    }

    fn worker_with_options(&mut self, name: &str, options: &[&str]) {
        let child = self
            .command()
            .env_remove("MESH_OPERATOR_TOKEN")
            .env("MESH_WORKER_TOKEN", WORKER)
            .args(["worker", "start", "--name", name])
            .args(options)
            .spawn()
            .unwrap();
        self.workers.push(Process(child));
    }

    fn command(&self) -> Command {
        let mut command = Command::new(BIN);
        command
            .current_dir(&self.dir)
            .env("MESH_CONTROLLER", &self.url)
            .env("MESH_OPERATOR_TOKEN", OPERATOR)
            .env_remove("MESH_CA");
        command
    }

    fn exec(&self, args: &[&str]) -> Output {
        let output = self.command().args(args).output().unwrap();
        assert!(
            output.status.success(),
            "{args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        output
    }

    fn json(&self, args: &[&str]) -> Value {
        serde_json::from_slice(&self.exec(args).stdout).unwrap()
    }

    fn submit(&self, argv: &[&str]) -> u64 {
        let mut args = vec!["submit", "--"];
        args.extend_from_slice(argv);
        self.json(&args)["id"].as_u64().unwrap()
    }

    fn logs(&self, id: u64) -> Output {
        self.exec(&["logs", &id.to_string()])
    }

    fn wait_for_nodes(&self, count: usize) {
        wait_until(|| {
            let nodes = self.json(&["nodes"]);
            let online = nodes
                .as_array()
                .unwrap()
                .iter()
                .filter(|worker| worker["online"] == true)
                .count();
            (online == count).then_some(())
        });
    }

    fn wait_for_job(&self, id: u64, state: &str) -> Value {
        wait_until(|| {
            let job = self.json(&["inspect", &id.to_string()]);
            assert!(
                job["state"] == state
                    || !matches!(
                        job["state"].as_str(),
                        Some("succeeded" | "failed" | "cancelled" | "lost")
                    ),
                "job {id} reached {} while waiting for {state}: {job}",
                job["state"]
            );
            (job["state"] == state).then_some(job)
        })
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        self.workers.clear();
        self.controller.take();
        let _ = fs::remove_dir_all(&self.dir);
    }
}

struct Process(Child);

impl Process {
    fn stop(self) {
        drop(self);
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn wait_until<T>(mut poll: impl FnMut() -> Option<T>) -> T {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        if let Some(value) = poll() {
            return value;
        }
        assert!(
            Instant::now() < deadline,
            "condition did not become true before the deadline"
        );
        thread::sleep(Duration::from_millis(50));
    }
}
