use mesh_protocol::v1::{
    artifact_service_client::ArtifactServiceClient, operator_service_client::OperatorServiceClient,
    worker_service_client::WorkerServiceClient, *,
};
use sha2::{Digest, Sha256};
use std::{
    fs,
    io::{BufRead, BufReader},
    os::unix::fs::PermissionsExt,
    path::Path,
    process::{Child, Command, Stdio},
    time::Duration,
};
use tonic::{
    Code, Request,
    transport::{Certificate, Channel, ClientTlsConfig, Endpoint, Identity},
};

struct Process(Child);
impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
fn openssl(dir: &Path, args: &[&str]) {
    let result = Command::new("openssl")
        .current_dir(dir)
        .args(args)
        .output()
        .expect("OpenSSL is required for the mTLS integration test");
    assert!(
        result.status.success(),
        "openssl: {}",
        String::from_utf8_lossy(&result.stderr)
    );
}
fn certificates(dir: &Path) {
    openssl(
        dir,
        &[
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-keyout",
            "ca.key",
            "-out",
            "ca.pem",
            "-days",
            "1",
            "-subj",
            "/CN=Mesh test CA",
        ],
    );
    for name in ["server", "client"] {
        openssl(
            dir,
            &[
                "req",
                "-newkey",
                "rsa:2048",
                "-nodes",
                "-keyout",
                &format!("{name}.key"),
                "-out",
                &format!("{name}.csr"),
                "-subj",
                &format!("/CN={name}"),
            ],
        );
        fs::write(
            dir.join("extensions"),
            if name == "server" {
                "subjectAltName=DNS:localhost\nextendedKeyUsage=serverAuth\n"
            } else {
                "extendedKeyUsage=clientAuth\n"
            },
        )
        .unwrap();
        openssl(
            dir,
            &[
                "x509",
                "-req",
                "-in",
                &format!("{name}.csr"),
                "-CA",
                "ca.pem",
                "-CAkey",
                "ca.key",
                "-CAcreateserial",
                "-out",
                &format!("{name}.pem"),
                "-days",
                "1",
                "-extfile",
                "extensions",
            ],
        );
    }
}
fn policy(dir: &Path, token: &str, role: &str, commands: &[&str]) {
    let p = serde_json::json!({"version":1,"principals":[
        {"id":"operator","role":role,"token_sha256":[hex::encode(Sha256::digest(token.as_bytes()))],"expires_at":4102444800u64,"native_commands":commands},
        {"id":"worker","role":"worker","token_sha256":[hex::encode(Sha256::digest("cd".repeat(32).as_bytes()))],"expires_at":4102444800u64,"worker_id":hex::encode(Sha256::digest([1;32]))}
    ]});
    let path = dir.join("policy.new");
    fs::write(&path, p.to_string()).unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
    fs::rename(path, dir.join("policy.json")).unwrap();
}
fn auth<T>(token: &str, value: T) -> Request<T> {
    let mut r = Request::new(value);
    r.metadata_mut()
        .insert("authorization", format!("Bearer {token}").parse().unwrap());
    r
}
async fn channel(dir: &Path, url: &str, client: bool) -> Result<Channel, tonic::transport::Error> {
    let mut tls = ClientTlsConfig::new()
        .ca_certificate(Certificate::from_pem(fs::read(dir.join("ca.pem")).unwrap()));
    if client {
        tls = tls.identity(Identity::from_pem(
            fs::read(dir.join("client.pem")).unwrap(),
            fs::read(dir.join("client.key")).unwrap(),
        ));
    }
    Endpoint::from_shared(url.to_owned())
        .unwrap()
        .connect_timeout(Duration::from_secs(2))
        .timeout(Duration::from_secs(2))
        .tls_config(tls)
        .unwrap()
        .connect()
        .await
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mtls_roles_enrollment_rotation_revocation_validation_and_quotas() {
    let dir = tempfile::tempdir().unwrap();
    certificates(dir.path());
    let token = "ab".repeat(32);
    policy(dir.path(), &token, "submitter", &["/bin/true"]);
    let mut child = Command::new(env!("CARGO_BIN_EXE_mesh"))
        .current_dir(dir.path())
        .args([
            "controller",
            "start",
            "--listen",
            "127.0.0.1:0",
            "--tls-cert",
            "server.pem",
            "--tls-key",
            "server.key",
            "--client-ca",
            "ca.pem",
            "--security-policy",
            "policy.json",
            "--artifact-quota",
            "1MiB",
            "--max-artifact-size",
            "512KiB",
        ])
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let stdout = child.stdout.take().unwrap();
    let _process = Process(child);
    let (sender, receiver) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let _ = sender.send(BufReader::new(stdout).lines().next());
    });
    let url = receiver
        .recv_timeout(Duration::from_secs(10))
        .unwrap()
        .unwrap()
        .unwrap()
        .replacen("127.0.0.1", "localhost", 1);
    if let Ok(channel) = channel(dir.path(), &url, false).await {
        assert!(
            OperatorServiceClient::new(channel)
                .features(auth(&token, Ack {}))
                .await
                .is_err()
        );
    }
    assert!(
        channel(dir.path(), &url.replacen("localhost", "127.0.0.1", 1), true)
            .await
            .is_err()
    );
    fs::write(dir.path().join("rogue.cnf"), "[req]\ndistinguished_name=dn\nx509_extensions=ext\nprompt=no\n[dn]\nCN=rogue\n[ext]\nbasicConstraints=critical,CA:FALSE\nextendedKeyUsage=clientAuth\nkeyUsage=digitalSignature\n").unwrap();
    openssl(
        dir.path(),
        &[
            "req",
            "-config",
            "rogue.cnf",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-keyout",
            "rogue.key",
            "-out",
            "rogue.pem",
            "-days",
            "1",
            "-subj",
            "/CN=rogue",
        ],
    );
    let rogue_tls = ClientTlsConfig::new()
        .ca_certificate(Certificate::from_pem(
            fs::read(dir.path().join("ca.pem")).unwrap(),
        ))
        .identity(Identity::from_pem(
            fs::read(dir.path().join("rogue.pem")).unwrap(),
            fs::read(dir.path().join("rogue.key")).unwrap(),
        ));
    if let Ok(rogue) = Endpoint::from_shared(url.clone())
        .unwrap()
        .tls_config(rogue_tls)
        .unwrap()
        .connect()
        .await
    {
        assert!(
            OperatorServiceClient::new(rogue)
                .features(auth(&token, Ack {}))
                .await
                .is_err()
        );
    }
    // A CA-trusted identity is insufficient without an authorized bearer token.
    let transport = channel(dir.path(), &url, true).await.unwrap();
    let mut operator = OperatorServiceClient::new(transport.clone());
    assert_eq!(
        operator
            .features(auth(&"ef".repeat(32), Ack {}))
            .await
            .unwrap_err()
            .code(),
        Code::Unauthenticated
    );
    operator.features(auth(&token, Ack {})).await.unwrap();
    let cli = Command::new(env!("CARGO_BIN_EXE_mesh"))
        .args([
            "nodes",
            "--controller",
            &url,
            "--ca",
            dir.path().join("ca.pem").to_str().unwrap(),
        ])
        .env("MESH_OPERATOR_TOKEN", &token)
        .env("MESH_TLS_CERT", dir.path().join("client.pem"))
        .env("MESH_TLS_KEY", dir.path().join("client.key"))
        .output()
        .unwrap();
    assert!(
        cli.status.success(),
        "{}",
        String::from_utf8_lossy(&cli.stderr)
    );

    assert_eq!(
        operator
            .configure_monitoring(auth(&token, MonitorConfiguration::default()))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    let task = |command: &str, id: u8| SubmitRequest {
        task: Some(Task {
            argv: vec![command.into()],
            max_attempts: 1,
            ..Default::default()
        }),
        request_id: vec![id; 16],
    };
    assert_eq!(
        operator
            .submit(auth(&token, task("/bin/sh", 1)))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    let mut malicious = task("/bin/true", 2);
    malicious
        .task
        .as_mut()
        .unwrap()
        .outputs
        .push(ArtifactOutput {
            path: "../../escape".into(),
            kind: ArtifactKind::Output as i32,
        });
    assert_eq!(
        operator
            .submit(auth(&token, malicious))
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );
    let mut oversized = task("/bin/true", 3);
    oversized
        .task
        .as_mut()
        .unwrap()
        .argv
        .push("x".repeat(65 * 1024));
    assert!(operator.submit(auth(&token, oversized)).await.is_err());
    let request = task("/bin/true", 4);
    let first = operator
        .submit(auth(&token, request.clone()))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        operator
            .submit(auth(&token, request))
            .await
            .unwrap()
            .into_inner()
            .id,
        first.id
    );
    let mut worker = WorkerServiceClient::new(transport.clone());
    assert_eq!(
        worker
            .register(auth(
                &"cd".repeat(32),
                RegisterRequest {
                    credentials: Some(WorkerCredentials {
                        key: vec![2; 32],
                        session: vec![3; 16]
                    }),
                    ..Default::default()
                }
            ))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    worker
        .register(auth(
            &"cd".repeat(32),
            RegisterRequest {
                credentials: Some(WorkerCredentials {
                    key: vec![1; 32],
                    session: vec![3; 16],
                }),
                name: "enrolled".into(),
                recovery_protocol: 1,
                capabilities: Some(Capabilities {
                    os: std::env::consts::OS.into(),
                    arch: std::env::consts::ARCH.into(),
                    cpu_parallelism: 1,
                    ..Default::default()
                }),
            },
        ))
        .await
        .unwrap();
    let mut artifacts = ArtifactServiceClient::new(transport);
    assert_eq!(
        artifacts
            .upload(auth(
                &token,
                tokio_stream::iter([ArtifactChunk {
                    artifact: Some(ArtifactDescriptor {
                        digest: format!("sha256:{}", "00".repeat(32)),
                        size: 512 * 1024 + 1,
                        kind: ArtifactKind::Input as i32
                    }),
                    ..Default::default()
                }])
            ))
            .await
            .unwrap_err()
            .code(),
        Code::ResourceExhausted
    );
    // Policy updates apply to an already-established TLS connection.
    let rotated = "ef".repeat(32);
    policy(dir.path(), &rotated, "observer", &[]);
    tokio::time::sleep(Duration::from_millis(1250)).await;
    assert_eq!(
        operator
            .features(auth(&token, Ack {}))
            .await
            .unwrap_err()
            .code(),
        Code::Unauthenticated
    );
    operator.features(auth(&rotated, Ack {})).await.unwrap();
    assert_eq!(
        operator
            .submit(auth(&rotated, task("/bin/true", 5)))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    let mut revoked: serde_json::Value =
        serde_json::from_slice(&fs::read(dir.path().join("policy.json")).unwrap()).unwrap();
    revoked["principals"][1]["expires_at"] = serde_json::json!(1);
    fs::write(dir.path().join("policy.new"), revoked.to_string()).unwrap();
    fs::set_permissions(
        dir.path().join("policy.new"),
        fs::Permissions::from_mode(0o600),
    )
    .unwrap();
    fs::rename(
        dir.path().join("policy.new"),
        dir.path().join("policy.json"),
    )
    .unwrap();
    tokio::time::sleep(Duration::from_millis(1250)).await;
    assert_eq!(
        worker
            .probe(auth(&"cd".repeat(32), ProbeRequest::default()))
            .await
            .unwrap_err()
            .code(),
        Code::Unauthenticated
    );
    fs::write(dir.path().join("policy.json"), b"invalid").unwrap();
    tokio::time::sleep(Duration::from_millis(1250)).await;
    assert_eq!(
        operator
            .features(auth(&rotated, Ack {}))
            .await
            .unwrap_err()
            .code(),
        Code::Unavailable
    );
    drop(_process);
    let backup = dir.path().join("backup");
    let restored = dir.path().join("restored");
    let offline = |args: &[&str]| {
        let result = Command::new(env!("CARGO_BIN_EXE_mesh"))
            .current_dir(dir.path())
            .arg("maintenance")
            .args(args)
            .output()
            .unwrap();
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
    };
    offline(&["backup", "--output", backup.to_str().unwrap()]);
    offline(&[
        "restore",
        "--backup",
        backup.to_str().unwrap(),
        "--output",
        restored.to_str().unwrap(),
    ]);
    offline(&[
        "check",
        "--db",
        restored.join("mesh.db").to_str().unwrap(),
        "--artifact-store",
        restored.join("artifacts").to_str().unwrap(),
    ]);
}

#[test]
fn remote_controller_fails_closed_without_managed_mtls() {
    let dir = tempfile::tempdir().unwrap();
    let result = Command::new(env!("CARGO_BIN_EXE_mesh"))
        .current_dir(dir.path())
        .args(["controller", "start", "--listen", "0.0.0.0:0"])
        .output()
        .unwrap();
    assert!(!result.status.success());
    assert!(String::from_utf8_lossy(&result.stderr).contains("remote listening requires TLS"));
    assert!(!dir.path().join("mesh.db").exists());
}
