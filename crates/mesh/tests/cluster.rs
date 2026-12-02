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
use sha2::Digest as _;

const BIN: &str = env!("CARGO_BIN_EXE_mesh");
const OPERATOR: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
const WORKER: &str = "abcdefabcdefabcdefabcdefabcdefabcdefabcdefabcdefabcdefabcdefabcd";

#[test]
fn stages_cached_inputs_collects_outputs_and_avoids_repeat_transfer() {
    let mut cluster = Cluster::new();
    cluster.worker_with_options("artifacts", &["--artifact-compression", "rle"]);
    cluster.wait_for_nodes(1);
    let input = cluster.dir.join("shared-input.bin");
    fs::write(&input, vec![0x5a; 2 * 1024 * 1024]).unwrap();
    let uploaded = cluster.json(&[
        "artifact",
        "put",
        input.to_str().unwrap(),
        "--compression",
        "rle",
    ]);
    let digest = uploaded["digest"].as_str().unwrap();

    let run = || {
        let specification = format!("{digest}=data/shared.bin");
        let response = cluster.json(&[
            "submit",
            "--input",
            &specification,
            "--output",
            "size.txt",
            "--",
            "/bin/sh",
            "-c",
            "wc -c < data/shared.bin > size.txt",
        ]);
        cluster.wait_for_job(response["id"].as_u64().unwrap(), "succeeded")
    };
    let first = run();
    assert_eq!(first["outputs"].as_array().unwrap().len(), 1);
    assert!(first["execution_metadata"].is_object());
    assert!(first["result_manifest"].is_object());
    let bytes_after_first = cluster.json(&["artifact", "inventory"])["metrics"]["bytes_read"]
        .as_u64()
        .unwrap();

    let second = run();
    let bytes_after_second = cluster.json(&["artifact", "inventory"])["metrics"]["bytes_read"]
        .as_u64()
        .unwrap();
    assert_eq!(bytes_after_second, bytes_after_first);

    let output_digest = second["outputs"][0]["artifact"]["digest"].as_str().unwrap();
    let downloaded = cluster.dir.join("downloaded-size.txt");
    cluster.exec(&[
        "artifact",
        "get",
        output_digest,
        "--output",
        downloaded.to_str().unwrap(),
    ]);
    assert_eq!(fs::read_to_string(downloaded).unwrap().trim(), "2097152");

    wait_until(|| {
        let nodes = cluster.json(&["nodes"]);
        (nodes[0]["capabilities"]["cache"]["cache_hits"]
            .as_u64()
            .unwrap_or_default()
            > 0)
        .then_some(())
    });
}

#[test]
fn reuses_directory_outputs_as_inputs_and_runs_a_staged_executable() {
    let mut cluster = Cluster::new();
    cluster.worker("directories");
    cluster.wait_for_nodes(1);
    let directory = cluster.dir.join("input");
    fs::create_dir_all(directory.join("nested")).unwrap();
    fs::write(directory.join("nested/data"), b"mesh\n").unwrap();
    let input = cluster.json(&["artifact", "put", directory.to_str().unwrap()]);
    let script = cluster.dir.join("worker.sh");
    fs::write(
        &script,
        b"#!/bin/sh\nmkdir -p results/nested\ncat source/nested/data > results/nested/data\n",
    )
    .unwrap();
    let executable = cluster.json(&[
        "artifact",
        "put",
        script.to_str().unwrap(),
        "--kind",
        "executable",
    ]);
    let specification = format!(
        "{}=source,{}=worker.sh",
        input["digest"].as_str().unwrap(),
        executable["digest"].as_str().unwrap()
    );
    let job = cluster.json(&[
        "submit",
        "--input",
        &specification,
        "--output",
        "results",
        "--",
        "./worker.sh",
    ]);
    let job = cluster.wait_for_job(job["id"].as_u64().unwrap(), "succeeded");
    let manifest = &job["outputs"][0]["artifact"];
    assert_eq!(manifest["kind"], "directory-manifest");
    let specification = format!("{}=restored", manifest["digest"].as_str().unwrap());
    let job = cluster.json(&[
        "submit",
        "--input",
        &specification,
        "--",
        "/bin/cat",
        "restored/nested/data",
    ]);
    let id = job["id"].as_u64().unwrap();
    cluster.wait_for_job(id, "succeeded");
    assert_eq!(cluster.logs(id).stdout, b"mesh\n");
}

#[tokio::test]
async fn fault_resumes_an_incomplete_upload_after_controller_crash() {
    use mesh_protocol::v1::{
        artifact_service_client::ArtifactServiceClient, worker_service_client::WorkerServiceClient,
        *,
    };
    use sha2::{Digest, Sha256};
    use tonic::Request;

    fn auth<T>(body: T) -> Request<T> {
        let mut request = Request::new(body);
        request
            .metadata_mut()
            .insert("authorization", format!("Bearer {WORKER}").parse().unwrap());
        request
    }

    let mut cluster = Cluster::new();
    let mut worker = WorkerServiceClient::connect(cluster.url.clone())
        .await
        .unwrap();
    let credentials = Some(WorkerCredentials {
        key: vec![14; 32],
        session: vec![15; 16],
    });
    worker
        .register(auth(RegisterRequest {
            credentials: credentials.clone(),
            name: "upload-fault".into(),
            recovery_protocol: 1,
            capabilities: Some(Capabilities {
                os: std::env::consts::OS.into(),
                arch: std::env::consts::ARCH.into(),
                cpu_parallelism: 1,
                cache: Some(ArtifactCacheInventory::default()),
                ..Default::default()
            }),
        }))
        .await
        .unwrap();
    let job = cluster.json(&["submit", "--output", "result.bin", "--", "/bin/true"])["id"]
        .as_u64()
        .unwrap();
    let task = worker
        .acquire(auth(AcquireRequest {
            credentials: credentials.clone(),
            multi_slot: true,
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner()
        .task
        .unwrap();
    let bytes = vec![0x2c; 1024 * 1024];
    let digest = format!("sha256:{}", hex::encode(Sha256::digest(&bytes)));
    let mut client = ArtifactServiceClient::connect(cluster.url.clone())
        .await
        .unwrap();
    let prefix = 32 * 1024;
    let descriptor = ArtifactDescriptor {
        digest: digest.clone(),
        size: bytes.len() as u64,
        kind: ArtifactKind::Output as i32,
    };
    let first = ArtifactChunk {
        artifact: Some(descriptor.clone()),
        data: bytes[..prefix].to_vec(),
        ..Default::default()
    };
    assert_eq!(
        client
            .upload(auth(tokio_stream::iter([first])))
            .await
            .unwrap_err()
            .code(),
        tonic::Code::Aborted
    );
    let report = ReportRequest {
        credentials,
        job_id: job,
        attempt: task.attempt,
        execution_id: task.execution_id,
        result: Some(ResultSummary {
            exit_code: Some(0),
            ..Default::default()
        }),
        logs: Some(JobLogs::default()),
        outputs: vec![CollectedArtifact {
            path: "result.bin".into(),
            artifact: Some(descriptor),
        }],
        ..Default::default()
    };
    assert_eq!(
        worker
            .report(auth(report.clone()))
            .await
            .unwrap_err()
            .code(),
        tonic::Code::NotFound
    );
    assert_eq!(
        cluster.json(&["inspect", &job.to_string()])["state"],
        "running"
    );
    let partial = cluster.json(&["artifact", "status", &digest]);
    assert_eq!(partial["committed_size"], prefix);
    assert_eq!(partial["complete"], false);
    let interrupted_at = Instant::now();
    cluster.restart();
    let source = cluster.dir.join("source");
    fs::write(&source, &bytes).unwrap();
    cluster.exec(&[
        "artifact",
        "put",
        source.to_str().unwrap(),
        "--kind",
        "output",
    ]);
    let mut worker = WorkerServiceClient::connect(cluster.url.clone())
        .await
        .unwrap();
    worker.report(auth(report.clone())).await.unwrap();
    worker.report(auth(report)).await.unwrap();
    assert_eq!(
        cluster.json(&["inspect", &job.to_string()])["state"],
        "succeeded"
    );
    eprintln!(
        "{{\"scenario\":\"interrupted_upload\",\"retained_bytes\":{prefix},\"recovery_ms\":{},\"succeeded\":1,\"submitted\":1}}",
        interrupted_at.elapsed().as_millis()
    );
    thread::scope(|scope| {
        for i in 0..3 {
            let destination = cluster.dir.join(format!("download-{i}"));
            let (cluster, digest, bytes) = (&cluster, &digest, &bytes);
            scope.spawn(move || {
                cluster.exec(&[
                    "artifact",
                    "get",
                    digest,
                    "--output",
                    destination.to_str().unwrap(),
                ]);
                assert_eq!(&fs::read(destination).unwrap(), bytes);
            });
        }
    });
}

#[test]
#[ignore = "release-mode artifact benchmark; run explicitly with --ignored --nocapture"]
fn benchmark_repeated_shared_dataset_workload() {
    let mut cluster = Cluster::new();
    let compression = std::env::var("MESH_BENCH_COMPRESSION").unwrap_or_else(|_| "none".into());
    cluster.worker_with_options("benchmark", &["--artifact-compression", &compression]);
    cluster.wait_for_nodes(1);
    let input = cluster.dir.join("benchmark-input.bin");
    fs::write(&input, vec![0x6d; 64 * 1024 * 1024]).unwrap();
    let uploaded = cluster.json(&["artifact", "put", input.to_str().unwrap()]);
    let digest = uploaded["digest"].as_str().unwrap();
    let mut completion_ms = Vec::new();
    let mut network_bytes = Vec::new();
    let mut uploaded_bytes = Vec::new();
    let mut metadata = Vec::new();
    let mut controller_rss_kib = 0u64;
    let mut worker_rss_kib = 0u64;
    for run in 0..5 {
        let before = cluster.json(&["artifact", "inventory"]);
        let specification = format!("{digest}=data/shared.bin");
        let output = format!("checksum-{run}.txt");
        let started = Instant::now();
        let submitted = cluster.json(&[
            "submit",
            "--input",
            &specification,
            "--output",
            &output,
            "--",
            "/bin/sh",
            "-c",
            &format!("cksum data/shared.bin > {output}"),
        ]);
        let id = submitted["id"].as_u64().unwrap().to_string();
        let job = wait_until(|| {
            controller_rss_kib = controller_rss_kib
                .max(process_rss_kib(cluster.controller.as_ref().unwrap().0.id()));
            worker_rss_kib = worker_rss_kib.max(process_rss_kib(cluster.workers[0].0.id()));
            let job = cluster.json(&["inspect", &id]);
            match job["state"].as_str() {
                Some("succeeded") => Some(job),
                Some("queued" | "running") => None,
                _ => panic!("benchmark task failed: {job}"),
            }
        });
        completion_ms.push(started.elapsed().as_millis() as u64);
        let after = cluster.json(&["artifact", "inventory"]);
        let delta = |field| {
            after["metrics"][field]
                .as_u64()
                .unwrap()
                .saturating_sub(before["metrics"][field].as_u64().unwrap())
        };
        network_bytes.push(delta("network_bytes_sent"));
        uploaded_bytes.push(delta("network_bytes_received"));
        metadata.push(
            job["execution_metadata"]["digest"]
                .as_str()
                .unwrap()
                .to_owned(),
        );
    }
    let mut staging_ms = Vec::new();
    let mut hits = 0;
    let mut misses = 0;
    for (index, digest) in metadata.iter().enumerate() {
        let path = cluster.dir.join(format!("metadata-{index}.json"));
        cluster.exec(&[
            "artifact",
            "get",
            digest,
            "--output",
            path.to_str().unwrap(),
        ]);
        let value: Value = serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
        staging_ms.push(value["staging_ms"].as_u64().unwrap());
        hits += value["cache_hits"].as_u64().unwrap();
        misses += value["cache_misses"].as_u64().unwrap();
    }
    let revision = command_text("git", &["rev-parse", "HEAD"]);
    let rustc = command_text("rustc", &["--version"]);
    println!(
        "{}",
        serde_json::json!({
            "source_revision": revision.trim(),
            "source_tree_sha256": source_tree_sha256(),
            "rustc": rustc.trim(),
            "host": command_text("uname", &["-smr"]).trim(),
            "compression": compression,
            "dataset_bytes": 64 * 1024 * 1024u64,
            "runs": 5,
            "network_bytes_sent_per_run": network_bytes,
            "network_bytes_received_per_run": uploaded_bytes,
            "cache_hits": hits,
            "cache_misses": misses,
            "cache_hit_rate": if hits + misses == 0 { 0.0 } else { hits as f64 / (hits + misses) as f64 },
            "staging_ms_per_run": staging_ms,
            "completion_ms_per_run": completion_ms,
            "max_sampled_controller_rss_kib": controller_rss_kib,
            "max_sampled_worker_rss_kib": worker_rss_kib,
        })
    );
}

fn source_tree_sha256() -> String {
    use sha2::{Digest, Sha256};
    let workspace = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    let paths = command_text(
        "git",
        &[
            "ls-files",
            "-z",
            "--cached",
            "--others",
            "--exclude-standard",
            "--",
            "Cargo.toml",
            "Cargo.lock",
            "crates",
        ],
    );
    let mut paths: Vec<_> = paths.split_terminator('\0').collect();
    paths.sort_unstable();
    let mut tree = Sha256::new();
    for path in paths {
        let bytes = fs::read(workspace.join(path)).unwrap();
        tree.update(path.as_bytes());
        tree.update([0]);
        tree.update(Sha256::digest(bytes));
    }
    hex::encode(tree.finalize())
}

fn process_rss_kib(pid: u32) -> u64 {
    let output = Command::new("ps")
        .args(["-o", "rss=", "-p", &pid.to_string()])
        .output()
        .unwrap();
    String::from_utf8_lossy(&output.stdout)
        .trim()
        .parse()
        .unwrap_or_default()
}

fn command_text(program: &str, args: &[&str]) -> String {
    let workspace = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    let output = Command::new(program)
        .current_dir(workspace)
        .args(args)
        .output()
        .unwrap();
    String::from_utf8_lossy(&output.stdout).into_owned()
}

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
        let mut command = Command::new(BIN);
        let scheduling = self.dir.join("scheduling.json");
        let scheduling_args: Vec<&str> = if scheduling.exists() {
            vec!["--scheduling-config", scheduling.to_str().unwrap()]
        } else {
            vec![]
        };
        let mut child = command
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
            .args(scheduling_args)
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
        Self::assert_success(args, &output);
        output
    }

    fn assert_success(args: &[&str], output: &Output) {
        assert!(
            output.status.success(),
            "{args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    fn json(&self, args: &[&str]) -> Value {
        serde_json::from_slice(&self.exec(args).stdout).unwrap()
    }

    fn poll_json(&self, args: &[&str]) -> Option<Value> {
        let output = self.command().args(args).output().unwrap();
        // A slow controller may miss one RPC deadline during recovery. The
        // outer wait bounds retries, and other errors still fail the test.
        if !output.status.success()
            && output
                .stderr
                .starts_with(b"mesh: status: DeadlineExceeded,")
        {
            return None;
        }
        Self::assert_success(args, &output);
        Some(serde_json::from_slice(&output.stdout).unwrap())
    }

    fn poll_job(&self, id: &str) -> Option<Value> {
        self.poll_json(&["inspect", id])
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
            let nodes = self.poll_json(&["nodes"])?;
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
        let key = id.to_string();
        wait_until(|| {
            let job = self.poll_job(&key)?;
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

#[test]
fn readiness_polling_retries_deadlines_and_rejects_other_errors() {
    let cluster = Cluster::new();
    let pid = cluster
        .controller
        .as_ref()
        .unwrap()
        .0
        .id()
        .try_into()
        .unwrap();
    // SAFETY: pid identifies the live controller owned by this harness.
    assert_eq!(unsafe { libc::kill(pid, libc::SIGSTOP) }, 0);
    let mut status = 0;
    // SAFETY: status is a valid output pointer; WUNTRACED observes this child's
    // stop without reaping it, so Process still owns its eventual termination.
    assert_eq!(
        unsafe { libc::waitpid(pid, &mut status, libc::WUNTRACED) },
        pid
    );
    assert!(libc::WIFSTOPPED(status));
    let pending = cluster.poll_json(&["nodes"]);
    // SAFETY: the same owned controller is stopped and has not been reaped.
    assert_eq!(unsafe { libc::kill(pid, libc::SIGCONT) }, 0);
    assert!(
        pending.is_none(),
        "a transient RPC deadline must remain retryable"
    );
    cluster.wait_for_nodes(0);
    assert!(
        std::panic::catch_unwind(|| cluster.poll_json(&["unknown-readiness-command"])).is_err(),
        "non-deadline command failures must still fail readiness polling"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fault_network_partition_and_controller_crash_preserve_a_live_attempt() {
    use tokio::{
        io::copy_bidirectional,
        net::{TcpListener, TcpStream},
        sync::watch,
    };

    let mut cluster = Cluster::new();
    let controller = cluster.url.strip_prefix("http://").unwrap().to_owned();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_url = format!("http://{}", listener.local_addr().unwrap());
    let (connected, connection) = watch::channel(true);
    let proxy = tokio::spawn(async move {
        while let Ok((mut worker, _)) = listener.accept().await {
            let mut connected = connection.clone();
            if !*connected.borrow_and_update() {
                continue;
            }
            let controller = controller.clone();
            tokio::spawn(async move {
                if let Ok(mut controller) = TcpStream::connect(controller).await {
                    tokio::select! {
                        _ = connected.changed() => {},
                        _ = copy_bidirectional(&mut worker, &mut controller) => {},
                    }
                }
            });
        }
    });

    cluster.worker_with_options("behind-proxy", &["--controller", &proxy_url]);
    cluster.wait_for_nodes(1);
    let job = cluster.submit(&["/bin/sh", "-c", "sleep 3; printf correct"]);
    let before = cluster.wait_for_job(job, "running");
    connected.send_replace(false);
    let previous_seen = wait_until(|| cluster.poll_json(&["nodes"]))[0]["last_seen_at_ms"]
        .as_u64()
        .unwrap();
    let fault_at = Instant::now();
    tokio::time::sleep(Duration::from_millis(750)).await;
    cluster.restart();
    let restored_at = Instant::now();
    connected.send_replace(true);
    let recovered_at = wait_until(|| {
        let worker = cluster.poll_json(&["nodes"])?;
        (worker[0]["last_seen_at_ms"].as_u64().unwrap() > previous_seen).then_some(Instant::now())
    });
    let after = cluster.wait_for_job(job, "succeeded");
    assert_eq!(after["execution_id"], before["execution_id"]);
    assert_eq!(after["attempt"], 1);
    assert_eq!(cluster.logs(job).stdout, b"correct");
    eprintln!(
        "{{\"scenario\":\"partition_and_controller_crash\",\"injected_ms\":{},\"recovery_ms\":{},\"completion_ms\":{},\"lost_steps\":0,\"succeeded\":1,\"submitted\":1}}",
        restored_at.duration_since(fault_at).as_millis(),
        recovered_at.duration_since(restored_at).as_millis(),
        fault_at.elapsed().as_millis()
    );
    proxy.abort();
}

#[test]
fn fault_worker_death_resumes_from_an_older_verified_checkpoint() {
    let mut cluster = Cluster::new();
    cluster.worker("checkpoint-source");
    cluster.wait_for_nodes(1);
    let script = r#"
      step=0
      if test "$1" != fresh; then step=$(cat "$1"); fi
      echo "resumed=$step"
      while test "$step" -lt 25; do
        sleep 0.22
        step=$((step + 1))
        printf '%d\n' "$step" > restart.tmp
        mv restart.tmp restart.bin
      done
      echo "completed=$step"
    "#;
    let resume =
        serde_json::json!(["/bin/sh", "-c", script, "mesh-checkpoint", "{checkpoint}"]).to_string();
    let job = cluster.json(&[
        "submit",
        "--attempts",
        "2",
        "--retry-initial-ms",
        "100",
        "--checkpoint",
        "restart.bin",
        "--checkpoint-format",
        "test-v1",
        "--checkpoint-interval-ms",
        "100",
        "--resume-argv",
        &resume,
        "--",
        "/bin/sh",
        "-c",
        script,
        "mesh-checkpoint",
        "fresh",
    ])["id"]
        .as_u64()
        .unwrap();
    let key = job.to_string();
    wait_until(|| {
        let job = cluster.poll_job(&key)?;
        (job["latest_checkpoint"]["sequence"].as_u64().unwrap_or(0) >= 3).then_some(())
    });
    let fault_at = Instant::now();
    cluster.workers.pop().unwrap().stop();
    let before = cluster.json(&["inspect", &key]);
    let checkpoint = &before["latest_checkpoint"]["artifact"];
    let digest = checkpoint["digest"]
        .as_str()
        .unwrap()
        .strip_prefix("sha256:")
        .unwrap();
    let object = cluster
        .dir
        .join("mesh-artifacts/objects")
        .join(&digest[..2])
        .join(digest);
    let checkpoint_step = fs::read_to_string(&object)
        .unwrap()
        .trim()
        .parse::<u64>()
        .unwrap();
    let source_work = cluster
        .dir
        .join(".mesh-cache")
        .join(hex::encode(sha2::Sha256::digest(b"checkpoint-source")))
        .join("work");
    let last_step = fs::read_dir(source_work)
        .unwrap()
        .filter_map(|entry| fs::read_to_string(entry.ok()?.path().join("restart.bin")).ok())
        .filter_map(|value| value.trim().parse::<u64>().ok())
        .max()
        .unwrap()
        .max(checkpoint_step);
    fs::write(
        object,
        vec![b'x'; checkpoint["size"].as_u64().unwrap() as usize],
    )
    .unwrap();
    cluster.restart();
    cluster.worker("checkpoint-destination");
    let resumed_at = wait_until(|| {
        let job = cluster.poll_job(&key)?;
        (job["attempt"] == 2 && job["state"] == "running").then_some(Instant::now())
    });
    let after = cluster.wait_for_job(job, "succeeded");
    let stdout = String::from_utf8(cluster.logs(job).stdout).unwrap();
    let resumed = stdout
        .lines()
        .next()
        .unwrap()
        .strip_prefix("resumed=")
        .unwrap()
        .parse::<u64>()
        .unwrap();
    assert!((1..checkpoint_step).contains(&resumed));
    assert!(stdout.contains("completed=25"));
    assert_ne!(after["execution_id"], before["execution_id"]);
    eprintln!(
        "{{\"scenario\":\"worker_kill_corrupt_checkpoint\",\"recovery_ms\":{},\"completion_ms\":{},\"lost_steps\":{},\"succeeded\":1,\"submitted\":1}}",
        resumed_at.duration_since(fault_at).as_millis(),
        fault_at.elapsed().as_millis(),
        last_step - resumed
    );
}

#[tokio::test]
async fn fault_replayed_assignment_and_delayed_conflicting_reports_are_fenced() {
    use mesh_protocol::v1::{worker_service_client::WorkerServiceClient, *};
    use tonic::{Code, Request};

    fn auth<T>(body: T) -> Request<T> {
        let mut request = Request::new(body);
        request
            .metadata_mut()
            .insert("authorization", format!("Bearer {WORKER}").parse().unwrap());
        request
    }

    let mut cluster = Cluster::new();
    let mut client = WorkerServiceClient::connect(cluster.url.clone())
        .await
        .unwrap();
    let credentials = Some(WorkerCredentials {
        key: vec![4; 32],
        session: vec![5; 16],
    });
    let register = RegisterRequest {
        credentials: credentials.clone(),
        name: "fault-probe".into(),
        capabilities: Some(Capabilities {
            os: std::env::consts::OS.into(),
            arch: std::env::consts::ARCH.into(),
            cpu_parallelism: 1,
            ..Default::default()
        }),
        recovery_protocol: 1,
    };
    client.register(auth(register.clone())).await.unwrap();
    let job = cluster.json(&[
        "submit",
        "--attempts",
        "2",
        "--retry-exit-codes",
        "42",
        "--retry-initial-ms",
        "600",
        "--",
        "/bin/true",
    ])["id"]
        .as_u64()
        .unwrap();
    let acquire = AcquireRequest {
        credentials: credentials.clone(),
        multi_slot: true,
        ..Default::default()
    };
    let first = client
        .acquire(auth(acquire.clone()))
        .await
        .unwrap()
        .into_inner()
        .task
        .unwrap();
    cluster.restart();
    let mut client = WorkerServiceClient::connect(cluster.url.clone())
        .await
        .unwrap();
    let replay = client
        .acquire(auth(acquire.clone()))
        .await
        .unwrap()
        .into_inner()
        .task
        .unwrap();
    assert_eq!(replay.execution_id, first.execution_id);
    assert_eq!(replay.attempt, first.attempt);
    client
        .heartbeat(auth(HeartbeatRequest {
            credentials: credentials.clone(),
            known: vec![Attempt {
                job_id: job,
                attempt: first.attempt,
            }],
            ..Default::default()
        }))
        .await
        .unwrap();
    let mut report = ReportRequest {
        job_id: job,
        attempt: first.attempt,
        credentials: credentials.clone(),
        execution_id: first.execution_id,
        logs: Some(JobLogs::default()),
        result: Some(ResultSummary {
            exit_code: Some(42),
            ..Default::default()
        }),
        ..Default::default()
    };
    client.report(auth(report.clone())).await.unwrap();
    assert!(
        client
            .acquire(auth(acquire.clone()))
            .await
            .unwrap()
            .into_inner()
            .task
            .is_none()
    );
    let fault_at = Instant::now();
    tokio::time::sleep(Duration::from_millis(650)).await;
    let second = client
        .acquire(auth(acquire.clone()))
        .await
        .unwrap()
        .into_inner()
        .task
        .unwrap();
    assert_eq!(second.attempt, 2);
    assert_ne!(second.execution_id, report.execution_id);
    assert_eq!(second.execution_id.len(), 16);
    client.report(auth(report.clone())).await.unwrap();
    report.result.as_mut().unwrap().exit_code = Some(0);
    assert_eq!(
        client
            .report(auth(report.clone()))
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );
    report.attempt = 2;
    assert_eq!(
        client
            .report(auth(report.clone()))
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );
    report.execution_id = second.execution_id;
    client.report(auth(report.clone())).await.unwrap();
    client.report(auth(report.clone())).await.unwrap();
    report.result.as_mut().unwrap().exit_code = Some(1);
    assert_eq!(
        client.report(auth(report)).await.unwrap_err().code(),
        Code::FailedPrecondition
    );
    assert_eq!(cluster.wait_for_job(job, "succeeded")["attempt"], 2);
    eprintln!(
        "{{\"scenario\":\"duplicate_delayed_messages\",\"recovery_ms\":{},\"succeeded\":1,\"submitted\":1}}",
        fault_at.elapsed().as_millis()
    );
}

#[test]
fn fault_administrative_drain_and_graceful_worker_exit_finish_existing_work() {
    let mut cluster = Cluster::new();
    cluster.worker_with_options(
        "drain",
        &["--identity", "stable.identity", "--drain-grace-secs", "5"],
    );
    cluster.wait_for_nodes(1);
    let worker = cluster.json(&["nodes"])[0]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let running = cluster.submit(&["/bin/sh", "-c", "sleep 2"]);
    cluster.wait_for_job(running, "running");
    assert_eq!(
        cluster.json(&["worker", "drain", &worker])["mode"],
        "draining"
    );
    let queued = cluster.submit(&["/usr/bin/true"]);
    cluster.wait_for_job(running, "succeeded");
    assert_eq!(
        cluster.json(&["inspect", &queued.to_string()])["state"],
        "queued"
    );
    cluster.restart();
    assert_eq!(cluster.json(&["nodes"])[0]["mode"], "draining");
    assert_eq!(
        cluster.json(&["worker", "restore", &worker])["mode"],
        "enabled"
    );
    cluster.wait_for_job(queued, "succeeded");

    let last = cluster.submit(&["/bin/sh", "-c", "sleep 2"]);
    cluster.wait_for_job(last, "running");
    let pid = cluster.workers[0].0.id() as i32;
    // SAFETY: pid identifies the live worker started by the harness.
    assert_eq!(unsafe { libc::kill(pid, libc::SIGTERM) }, 0);
    cluster.wait_for_job(last, "succeeded");
    cluster.wait_for_nodes(0);
    assert_eq!(
        cluster.json(&["worker", "remove", &worker])["mode"],
        "removed"
    );
    cluster.worker_with_options("drain", &["--identity", "stable.identity"]);
    wait_until(|| cluster.workers.last_mut().unwrap().0.try_wait().unwrap());
    assert_eq!(cluster.json(&["nodes"])[0]["mode"], "removed");
    eprintln!("{{\"scenario\":\"drain_restore_and_remove\",\"succeeded\":3,\"submitted\":3}}");
}

#[test]
fn configured_cpu_reserve_blocks_new_work_and_streams_runtime_telemetry() {
    let mut cluster = Cluster::new();
    fs::write(
        cluster.dir.join("scheduling.json"),
        r#"{"mode":"balanced","resources":{"reserve_cpu_slots":4096}}"#,
    )
    .unwrap();
    cluster.restart();
    cluster.worker("interactive");
    cluster.wait_for_nodes(1);
    let id = cluster.submit(&["/bin/echo", "reserve"]);
    wait_until(|| {
        let nodes = cluster.json(&["nodes"]);
        (nodes[0]["capabilities"]["telemetry"]["cpu_utilization_percent"]["kind"] == "measured")
            .then_some(())
    });
    assert_eq!(
        cluster.json(&["inspect", &id.to_string()])["state"],
        "queued"
    );
    fs::write(
        cluster.dir.join("scheduling.json"),
        r#"{"mode":"balanced"}"#,
    )
    .unwrap();
    cluster.restart();
    cluster.wait_for_job(id, "succeeded");
}
#[test]
fn energy_evaluation_cli_reports_unknown_physical_energy() {
    let output = Command::new(BIN)
        .args(["scheduler", "energy-evaluate", "--tasks", "30"])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let reports: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(reports.as_array().unwrap().len(), 5);
    for report in reports.as_array().unwrap() {
        assert!(report["simulated"].as_bool().unwrap());
        assert!(report["measured_total_joules"].is_null());
    }
}

#[test]
fn monitoring_observes_live_output_attempts_admin_actions_and_durable_retention() {
    let mut cluster = Cluster::new();
    cluster.worker_with_options("monitored", &["--no-benchmark"]);
    cluster.wait_for_nodes(1);
    let status = cluster.json(&["monitor", "status", "--json"]);
    assert_eq!(status["online_workers"], 1);
    assert_eq!(status["workflows"]["available"], false);
    assert_eq!(status["benchmark_history"]["available"], false);
    let worker = status["workers"][0]["id"].as_str().unwrap().to_owned();
    let id = cluster.submit(&[
        "/bin/sh",
        "-c",
        "printf early; sleep 4; printf late; printf err >&2",
    ]);
    let key = id.to_string();
    cluster.wait_for_job(id, "running");
    wait_until(|| {
        let logs = cluster.json(&["monitor", "logs", &key]);
        (logs["stdout"] == "early").then_some(())
    });
    assert_eq!(cluster.json(&["inspect", &key])["state"], "running");
    let explain = cluster.json(&["monitor", "explain", &key]);
    assert!(
        explain["explanation"]["recorded_reason"]
            .as_str()
            .unwrap()
            .contains("FIFO")
    );
    cluster.wait_for_job(id, "succeeded");
    let logs = cluster.json(&["monitor", "logs", &key]);
    assert_eq!(logs["stdout"], "earlylate");
    assert_eq!(logs["stderr"], "err");
    let trace = cluster.json(&["monitor", "trace", &key]);
    let events = trace["events"].as_array().unwrap();
    assert_eq!(events.len(), 3);
    assert!(events[1]["execution_id"].as_str().unwrap().len() == 32);
    assert_eq!(events[1]["execution_id"], events[2]["execution_id"]);
    assert!(events[2]["duration_ms"].as_u64().unwrap() > 0);
    let cursor = events.last().unwrap()["id"].as_u64().unwrap().to_string();
    assert_eq!(
        cluster.json(&["monitor", "drain", &worker])["mode"],
        "draining"
    );
    let queued = cluster.submit(&["/bin/false"]);
    assert_eq!(
        cluster.json(&["inspect", &queued.to_string()])["state"],
        "queued"
    );
    assert!(
        cluster.json(&["monitor", "queue"])["jobs"]
            .as_array()
            .unwrap()
            .iter()
            .any(|j| j["id"] == queued)
    );
    cluster.json(&["monitor", "restore", &worker]);
    cluster.wait_for_job(queued, "failed");
    let incremental = cluster.json(&["monitor", "history", "--after-event", &cursor]);
    assert!(
        incremental["events"]
            .as_array()
            .unwrap()
            .iter()
            .all(|e| e["id"].as_u64().unwrap() > cursor.parse::<u64>().unwrap())
    );
    let invalid = cluster
        .command()
        .args(["monitor", "status", "--limit", "201"])
        .output()
        .unwrap();
    assert!(!invalid.status.success());
    let denied = cluster
        .command()
        .env("MESH_OPERATOR_TOKEN", WORKER)
        .args(["monitor", "status"])
        .output()
        .unwrap();
    assert!(!denied.status.success());
    let config = cluster.dir.join("retention.json");
    fs::write(
        &config,
        r#"{"max_events":64,"log_jobs":1,"retention_ms":60000}"#,
    )
    .unwrap();
    cluster.json(&["monitor", "config", "--set", config.to_str().unwrap()]);
    wait_until(|| {
        let logs = cluster.json(&["monitor", "logs", &key]);
        (logs["available"] == false).then_some(())
    });
    cluster.restart();
    assert_eq!(
        cluster.json(&["monitor", "config"])["config"]["log_jobs"],
        1
    );
    assert_eq!(
        cluster.json(&["monitor", "trace", &key])["events"]
            .as_array()
            .unwrap()
            .len(),
        3
    );
    let metrics = cluster.exec(&["monitor", "metrics"]);
    let metrics = String::from_utf8(metrics.stdout).unwrap();
    assert!(metrics.contains("mesh_jobs{state=\"failed\"} 1"));
}

#[cfg(feature = "web")]
#[test]
fn monitoring_web_auth_stream_and_mutations_use_real_controller_state() {
    use std::io::{Read, Write};
    fn http(address: &str, method: &str, path: &str, token: Option<&str>) -> String {
        let mut stream = std::net::TcpStream::connect(address).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        write!(
            stream,
            "{method} {path} HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n{}\r\n",
            token
                .map(|t| format!("Authorization: Bearer {t}\r\n"))
                .unwrap_or_default()
        )
        .unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).unwrap();
        response
    }
    let mut cluster = Cluster::new();
    cluster.worker_with_options("web-worker", &["--no-benchmark"]);
    cluster.wait_for_nodes(1);
    let mut child = cluster
        .command()
        .args(["monitor", "web", "--listen", "127.0.0.1:0"])
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let stdout = child.stdout.take().unwrap();
    let _gateway = Process(child);
    let mut lines = BufReader::new(stdout).lines();
    let url = lines.next().unwrap().unwrap();
    let addr = url.strip_prefix("http://").unwrap();
    assert!(http(addr, "GET", "/", None).contains("MESHCOMPUTE"));
    assert!(http(addr, "GET", "/api/snapshot", None).starts_with("HTTP/1.1 401"));
    let snapshot = http(addr, "GET", "/api/snapshot", Some(OPERATOR));
    assert!(snapshot.starts_with("HTTP/1.1 200"));
    assert!(snapshot.contains("web-worker"));
    assert!(snapshot.contains("content-security-policy:"));
    assert!(http(addr, "GET", "/api/metrics", Some(WORKER)).starts_with("HTTP/1.1 401"));
    let worker = cluster.json(&["monitor", "status"])["workers"][0]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(
        http(
            addr,
            "POST",
            &format!("/api/worker/{worker}/drain"),
            Some(OPERATOR)
        )
        .contains("draining")
    );
    assert_eq!(
        cluster.json(&["monitor", "worker", &worker])["workers"][0]["mode"],
        "draining"
    );
    let mut stream = std::net::TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(3)))
        .unwrap();
    write!(
        stream,
        "GET /api/events HTTP/1.1\r\nHost: {addr}\r\nAuthorization: Bearer {OPERATOR}\r\n\r\n"
    )
    .unwrap();
    let mut bytes = [0u8; 32768];
    let mut data = Vec::new();
    while !String::from_utf8_lossy(&data).contains("web-worker") {
        let n = stream.read(&mut bytes).unwrap();
        assert!(n > 0);
        data.extend_from_slice(&bytes[..n]);
    }
    let response = String::from_utf8_lossy(&data);
    assert!(response.contains("text/event-stream"));
    assert!(response.contains("event: snapshot"));
}

#[cfg(feature = "tui")]
#[test]
fn terminal_monitor_reads_real_data_and_restores_terminal_after_quit_or_termination() {
    let mut cluster = Cluster::new();
    cluster.worker_with_options("terminal-worker", &["--no-benchmark"]);
    cluster.wait_for_nodes(1);
    let script = r#"
import fcntl, os, pty, select, signal, struct, subprocess, termios, time
signal.alarm(30)
for shutdown in ('quit', 'term'):
    master, slave = pty.openpty()
    fcntl.ioctl(slave, termios.TIOCSWINSZ, struct.pack("HHHH", 24, 120, 0, 0))
    original = termios.tcgetattr(slave)
    def session():
        os.setsid()
        fcntl.ioctl(0, termios.TIOCSCTTY, 0)
    process = subprocess.Popen([os.environ['MESH_BIN'], 'monitor', 'tui'], stdin=slave, stdout=slave, stderr=slave, preexec_fn=session)
    os.close(slave)
    try:
        observed = bytearray()
        deadline = time.monotonic() + 15
        while b'terminal-worker' not in observed and time.monotonic() < deadline:
            ready, _, _ = select.select([master], [], [], 0.2)
            if ready:
                observed.extend(os.read(master, 65536))
            if process.poll() is not None:
                raise AssertionError('terminal exited early: ' + repr(bytes(observed)))
        assert b'terminal-worker' in observed, repr(bytes(observed))
        if shutdown == 'quit':
            os.write(master, b'q')
        else:
            process.send_signal(signal.SIGTERM)
        deadline = time.monotonic() + 5
        while process.poll() is None and time.monotonic() < deadline:
            ready, _, _ = select.select([master], [], [], 0.1)
            if ready:
                try:
                    os.read(master, 65536)
                except OSError:
                    break
        exit_status=process.wait(timeout=2)
        assert exit_status == 0, (shutdown,exit_status,bytes(observed)[-1024:])
        restored = termios.tcgetattr(master)
        assert restored == original, (original, restored)
    finally:
        os.close(master)
        if process.poll() is None:
            process.kill()
            process.wait(timeout=3)
"#;
    let output = Command::new("python3")
        .env("MESH_BIN", BIN)
        .env("MESH_CONTROLLER", &cluster.url)
        .env("MESH_OPERATOR_TOKEN", OPERATOR)
        .env_remove("MESH_CA")
        .args(["-c", script])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn worker_execution_policy_rejects_commands_and_limits_assignment_duration() {
    use std::os::unix::fs::PermissionsExt;
    let mut cluster = Cluster::new();
    let policy = cluster.dir.join("execution.json");
    fs::write(
        &policy,
        r#"{"native_commands":["/bin/sh"],"max_task_seconds":1}"#,
    )
    .unwrap();
    fs::set_permissions(&policy, fs::Permissions::from_mode(0o600)).unwrap();
    cluster.worker_with_options(
        "restricted",
        &[
            "--no-benchmark",
            "--execution-policy",
            policy.to_str().unwrap(),
        ],
    );
    cluster.wait_for_nodes(1);
    let denied = cluster.submit(&["/bin/true"]);
    let job = cluster.wait_for_job(denied, "failed");
    assert!(
        job["result"]["error"]
            .as_str()
            .unwrap()
            .contains("execution policy denied")
    );
    let started = Instant::now();
    let bounded = cluster.submit(&["/bin/sh", "-c", "sleep 30"]);
    cluster.wait_for_job(bounded, "failed");
    assert!(started.elapsed() < Duration::from_secs(8));
    let cwd = cluster.submit(&["/bin/sh", "-c", "pwd"]);
    cluster.wait_for_job(cwd, "succeeded");
    let logs = cluster.logs(cwd);
    let path = String::from_utf8(logs.stdout).unwrap();
    assert!(path.contains("/work/job-"));
    assert_ne!(path.trim(), cluster.dir.to_str().unwrap());
}
