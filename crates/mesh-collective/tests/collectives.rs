use mesh_collective::*;
use std::{
    net::TcpListener,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
static EPOCH: AtomicU64 = AtomicU64::new(0);
// Each test releases ephemeral probe sockets before group admission rebinds them.
// Isolate that reservation gap from other fixtures; ranks within each test still
// run concurrently, including the separate-runtime teardown regression.
static NETWORK_FIXTURE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
const TOKEN: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
fn fixture(n: usize) -> Group {
    let ports: Vec<_> = (0..=n)
        .map(|_| TcpListener::bind("127.0.0.1:0").unwrap())
        .collect();
    Group {
        version: WIRE_VERSION,
        id: "test".into(),
        epoch: EPOCH.fetch_add(1, Ordering::SeqCst).to_string(),
        control_address: ports[n].local_addr().unwrap(),
        members: (0..n)
            .map(|rank| Member {
                worker_id: format!("worker-{rank}"),
                session: "attempt-1".into(),
                data_address: ports[rank].local_addr().unwrap(),
                domain: format!("host-{}", if n == 4 { rank % 2 } else { rank / 2 }),
                architecture: std::env::consts::ARCH.into(),
            })
            .collect(),
    }
}
fn tensor(values: &[f64]) -> Tensor {
    Tensor::from_f64(values).unwrap()
}
fn options() -> Options {
    Options {
        timeout: Duration::from_secs(10),
        ..Options::default()
    }
}
async fn join(group: Group, rank: usize) -> WorkerGroup {
    WorkerGroup::join(
        group,
        &format!("worker-{rank}"),
        "attempt-1",
        TOKEN,
        None,
        &options(),
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn prebound_listeners_remain_reserved_and_must_match_admitted_endpoints() {
    let data = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let control = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let group = Group {
        version: WIRE_VERSION,
        id: "reserved-listeners".into(),
        epoch: "one".into(),
        control_address: control.local_addr().unwrap(),
        members: vec![Member {
            worker_id: "worker".into(),
            session: "session".into(),
            data_address: data.local_addr().unwrap(),
            domain: "local".into(),
            architecture: std::env::consts::ARCH.into(),
        }],
    };
    assert!(TcpListener::bind(group.members[0].data_address).is_err());
    assert!(TcpListener::bind(group.control_address).is_err());
    let wrong = BoundListeners {
        data: tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap(),
        control: None,
    };
    let rejected = WorkerGroup::join_with_listeners(
        group.clone(),
        "worker",
        "session",
        TOKEN,
        None,
        &options(),
        wrong,
    )
    .await;
    assert!(
        rejected
            .err()
            .unwrap()
            .to_string()
            .contains("data listener does not match")
    );
    let admitted = WorkerGroup::join_with_listeners(
        group.clone(),
        "worker",
        "session",
        TOKEN,
        None,
        &options(),
        BoundListeners {
            data,
            control: Some(control),
        },
    )
    .await
    .unwrap();
    assert_eq!(admitted.manifest(), &group);
    admitted.close(&options()).await.unwrap();
}
fn values(t: &Tensor) -> Vec<f64> {
    t.as_f64().unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_collective_algorithm_root_and_uneven_chunk() {
    let _fixture = NETWORK_FIXTURE.lock().await;
    for n in [1, 2, 3, 4, 5] {
        let group = fixture(n);
        let mut tasks = vec![];
        for rank in 0..n {
            let group = group.clone();
            tasks.push(tokio::spawn(async move {
                let group = join(group, rank).await;
                let comm = group.communicator(7);
                let opts = options();
                for root in 0..n {
                    for algorithm in [Algorithm::Linear, Algorithm::Tree, Algorithm::Hierarchical] {
                        let output = comm
                            .execute(
                                Operation::Broadcast { root, algorithm },
                                vec![tensor(&[rank as f64, 17.0])],
                                &opts,
                            )
                            .await
                            .unwrap();
                        assert_eq!(values(&output[0]), vec![root as f64, 17.0]);
                        for reduction in [
                            Reduction::Sum,
                            Reduction::Product,
                            Reduction::Min,
                            Reduction::Max,
                        ] {
                            let output = comm
                                .execute(
                                    Operation::Reduce {
                                        root,
                                        reduction,
                                        algorithm,
                                    },
                                    vec![tensor(&[(rank + 1) as f64])],
                                    &opts,
                                )
                                .await
                                .unwrap();
                            if rank == root {
                                let expected = match reduction {
                                    Reduction::Sum => (n * (n + 1) / 2) as f64,
                                    Reduction::Product => (1..=n).product::<usize>() as f64,
                                    Reduction::Min => 1.0,
                                    Reduction::Max => n as f64,
                                };
                                assert_eq!(values(&output[0]), vec![expected]);
                            } else {
                                assert!(output.is_empty());
                            }
                        }
                    }
                    let scatter = if rank == root {
                        (0..n).map(|i| tensor(&[i as f64])).collect()
                    } else {
                        vec![tensor(&[0.0])]
                    };
                    let output = comm
                        .execute(Operation::Scatter { root }, scatter, &opts)
                        .await
                        .unwrap();
                    assert_eq!(values(&output[0]), vec![rank as f64]);
                    let output = comm
                        .execute(
                            Operation::Gather { root },
                            vec![tensor(&[rank as f64])],
                            &opts,
                        )
                        .await
                        .unwrap();
                    if rank == root {
                        assert_eq!(
                            output.iter().map(|t| values(t)[0]).collect::<Vec<_>>(),
                            (0..n).map(|i| i as f64).collect::<Vec<_>>()
                        );
                    } else {
                        assert!(output.is_empty());
                    }
                }
                for algorithm in [
                    Algorithm::Linear,
                    Algorithm::Tree,
                    Algorithm::Ring,
                    Algorithm::RecursiveDoubling,
                    Algorithm::Hierarchical,
                ] {
                    if algorithm == Algorithm::RecursiveDoubling && !n.is_power_of_two() {
                        continue;
                    }
                    for count in [0, 1, 2, 7, 32] {
                        let input = tensor(&vec![(rank + 1) as f64; count]);
                        let output = comm
                            .execute(
                                Operation::AllReduce {
                                    reduction: Reduction::Sum,
                                    algorithm,
                                },
                                vec![input],
                                &opts,
                            )
                            .await
                            .unwrap();
                        assert_eq!(values(&output[0]), vec![(n * (n + 1) / 2) as f64; count]);
                    }
                }
                for algorithm in [
                    Algorithm::Linear,
                    Algorithm::Ring,
                    Algorithm::RecursiveDoubling,
                ] {
                    if algorithm == Algorithm::RecursiveDoubling && !n.is_power_of_two() {
                        continue;
                    }
                    for count in [0, 3] {
                        let output = comm
                            .execute(
                                Operation::AllGather { algorithm },
                                vec![tensor(&vec![rank as f64; count])],
                                &opts,
                            )
                            .await
                            .unwrap();
                        for (i, t) in output.iter().enumerate() {
                            assert_eq!(values(t), vec![i as f64; count]);
                        }
                    }
                }
                let output = comm
                    .execute(
                        Operation::AllToAll,
                        (0..n)
                            .map(|destination| tensor(&[(rank * 100 + destination) as f64]))
                            .collect(),
                        &opts,
                    )
                    .await
                    .unwrap();
                for (source, t) in output.iter().enumerate() {
                    assert_eq!(values(t), vec![(source * 100 + rank) as f64]);
                }
                comm.execute(Operation::Barrier, vec![], &opts)
                    .await
                    .unwrap();
                group.close(&opts).await.unwrap();
            }));
        }
        for task in tasks {
            task.await.unwrap();
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn asynchronous_tag_and_context_matching_and_large_duplex() {
    let _fixture = NETWORK_FIXTURE.lock().await;
    let group = fixture(2);
    let mut tasks = vec![];
    for rank in 0..2 {
        let group = group.clone();
        tasks.push(tokio::spawn(async move {
            let group = join(group, rank).await;
            let a = group.communicator(10);
            let b = group.communicator(20);
            let opts = options();
            if rank == 0 {
                b.send(1, 9, &tensor(&[20.0]), &opts).await.unwrap();
                a.send(1, 8, &tensor(&[8.0]), &opts).await.unwrap();
                a.send(1, 9, &tensor(&[9.0]), &opts).await.unwrap();
            } else {
                let (x, y, z) = tokio::try_join!(
                    a.receive(0, 9, &opts),
                    a.receive(0, 8, &opts),
                    b.receive(0, 9, &opts)
                )
                .unwrap();
                assert_eq!(values(&x), vec![9.0]);
                assert_eq!(values(&y), vec![8.0]);
                assert_eq!(values(&z), vec![20.0]);
            }
            let large = tensor(&vec![rank as f64; 256 * 1024]);
            let (_, received) = tokio::try_join!(
                a.send(1 - rank, 100, &large, &opts),
                a.receive(1 - rank, 100, &opts)
            )
            .unwrap();
            assert_eq!(values(&received), vec![(1 - rank) as f64; 256 * 1024]);
            a.execute(Operation::Barrier, vec![], &opts).await.unwrap();
            let traffic = group.traffic();
            assert!(traffic.sent_frames > 0 && traffic.received_frames > 0);
            assert!(
                traffic.sent_frame_bytes > large.bytes().len() as u64
                    && traffic.received_frame_bytes > large.bytes().len() as u64
            );
            group.close(&opts).await.unwrap();
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mismatched_operations_and_layouts_abort_every_rank() {
    let _fixture = NETWORK_FIXTURE.lock().await;
    for layout_mismatch in [false, true] {
        let manifest = fixture(3);
        let admitted = Arc::new(tokio::sync::Barrier::new(3));
        let mut tasks = vec![];
        for rank in 0..3 {
            let manifest = manifest.clone();
            let admitted = admitted.clone();
            tasks.push(tokio::spawn(async move {
                let group = join(manifest, rank).await;
                // Inject failure only after every caller has returned from join.
                // A group abort can legitimately fail a still-pending admission.
                admitted.wait().await;
                let op = if rank == 1 && !layout_mismatch {
                    Operation::Broadcast {
                        root: 0,
                        algorithm: Algorithm::Tree,
                    }
                } else {
                    Operation::AllReduce {
                        reduction: Reduction::Sum,
                        algorithm: Algorithm::Tree,
                    }
                };
                let input = tensor(&vec![1.0; if layout_mismatch && rank == 1 { 2 } else { 1 }]);
                let error = group
                    .communicator(0)
                    .execute(op, vec![input], &options())
                    .await
                    .unwrap_err();
                assert!(!error.to_string().is_empty());
            }));
        }
        for task in tasks {
            tokio::time::timeout(Duration::from_secs(2), task)
                .await
                .unwrap()
                .unwrap();
        }
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn disconnect_timeout_cancellation_and_dropped_future_terminate_group() {
    let _fixture = NETWORK_FIXTURE.lock().await;
    for case in 0..4 {
        let manifest = fixture(2);
        let (left, right) = tokio::join!(join(manifest.clone(), 0), join(manifest, 1));
        let a = left.communicator(0);
        let b = right.communicator(0);
        let remote =
            tokio::spawn(async move { b.execute(Operation::Barrier, vec![], &options()).await });
        let opts = Options {
            timeout: Duration::from_millis(100),
            ..Options::default()
        };
        match case {
            0 => {
                drop(a);
                drop(left);
            }
            1 => {
                assert!(
                    a.receive(1, 99, &opts)
                        .await
                        .unwrap_err()
                        .to_string()
                        .contains("deadline")
                );
            }
            2 => {
                opts.cancellation.cancel();
                assert!(
                    a.receive(1, 99, &opts)
                        .await
                        .unwrap_err()
                        .to_string()
                        .contains("cancelled")
                );
            }
            _ => {
                let a = a.clone();
                let task = tokio::spawn(async move { a.receive(1, 99, &options()).await });
                tokio::time::sleep(Duration::from_millis(30)).await;
                task.abort();
                let _ = task.await;
            }
        }
        assert!(
            tokio::time::timeout(Duration::from_secs(2), remote)
                .await
                .unwrap()
                .unwrap()
                .is_err()
        );
        drop(right);
    }
}
#[tokio::test]
async fn absent_member_and_invalid_admission_are_bounded() {
    let _fixture = NETWORK_FIXTURE.lock().await;
    let manifest = fixture(2);
    let opts = Options {
        timeout: Duration::from_millis(100),
        ..Options::default()
    };
    assert!(
        WorkerGroup::join(
            manifest.clone(),
            "worker-0",
            "stale-session",
            TOKEN,
            None,
            &opts
        )
        .await
        .is_err()
    );
    assert!(
        WorkerGroup::join(manifest, "worker-0", "attempt-1", TOKEN, None, &opts)
            .await
            .is_err()
    );
    let mut manifest = fixture(1);
    manifest.members[0].data_address = "192.0.2.1:3000".parse().unwrap();
    assert!(
        WorkerGroup::join(manifest, "worker-0", "attempt-1", TOKEN, None, &opts)
            .await
            .unwrap_err_string()
            .contains("TLS")
    );
}
// Avoid requiring Debug on a connection just to inspect an admission error.
trait ErrorString {
    fn unwrap_err_string(self) -> String;
}
impl<T> ErrorString for anyhow::Result<T> {
    fn unwrap_err_string(self) -> String {
        match self {
            Err(e) => e.to_string(),
            Ok(_) => panic!("expected error"),
        }
    }
}

#[test]
fn portable_formats_integer_overflow_and_float_contract() {
    for (dtype, width) in [
        (DType::I8, 1),
        (DType::U8, 1),
        (DType::I16, 2),
        (DType::U16, 2),
        (DType::I32, 4),
        (DType::U32, 4),
        (DType::I64, 8),
        (DType::U64, 8),
        (DType::F32, 4),
        (DType::F64, 8),
    ] {
        let bytes: Vec<u8> = (0..width * 6).map(|i| i as u8).collect();
        let t = Tensor::new(dtype, vec![2, 3], bytes.clone(), Endian::Big).unwrap();
        assert_eq!(t.export(Endian::Big), bytes);
        assert_eq!(Tensor::decode(&t.encode().unwrap()).unwrap(), t);
    }
    let mut a = Tensor::new(DType::U8, vec![1], vec![255], Endian::Little).unwrap();
    let b = Tensor::new(DType::U8, vec![1], vec![2], Endian::Little).unwrap();
    a.combine(&b, Reduction::Sum).unwrap();
    assert_eq!(a.bytes(), &[1]);
    let mut a = tensor(&[f64::NAN, -0.0, f64::INFINITY]);
    a.combine(&tensor(&[1.0, 0.0, f64::NEG_INFINITY]), Reduction::Min)
        .unwrap();
    let a = values(&a);
    assert!(a[0].is_nan());
    assert_eq!(a[1].to_bits(), (-0.0f64).to_bits());
    assert_eq!(a[2], f64::NEG_INFINITY);
    assert!(Tensor::new(DType::F64, vec![u64::MAX, 2], vec![], Endian::Little).is_err());
    assert!(Tensor::new(DType::U8, vec![1; 17], vec![0], Endian::Little).is_err());
    assert!(Tensor::decode(&[0, 0, 255, 255]).is_err());
    assert!(Tensor::decode(&[]).is_err());
    assert!(require_staging_backend("cuda").is_err());
    let mut group = fixture(2);
    group.members[1].worker_id = group.members[0].worker_id.clone();
    assert!(group.validate().is_err());
}

#[cfg(all(feature = "metal", target_os = "macos"))]
#[test]
fn real_metal_private_memory_staging() {
    let input = tensor(&[1.25, -4.0, 1e30]);
    match metal::MetalStaging::new(&input) {
        Ok(mut device) => {
            assert_eq!(device.download().unwrap(), input);
            let output = tensor(&[2.0, 3.0, 4.0]);
            device.upload(&output).unwrap();
            assert_eq!(device.download().unwrap(), output);
        }
        Err(error) => {
            eprintln!("Metal device unavailable: {error}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn wrong_capability_manifest_and_unsupported_algorithm_fail_explicitly() {
    let _fixture = NETWORK_FIXTURE.lock().await;
    for case in 0..3 {
        let left = fixture(2);
        let mut right = left.clone();
        if case == 1 {
            right.epoch = "wrong-epoch".into();
        }
        let opts = Options {
            timeout: Duration::from_millis(500),
            ..Options::default()
        };
        let (a, b) = tokio::join!(
            WorkerGroup::join(left, "worker-0", "attempt-1", TOKEN, None, &opts),
            WorkerGroup::join(
                right,
                "worker-1",
                "attempt-1",
                if case == 0 {
                    "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"
                } else {
                    TOKEN
                },
                None,
                &opts
            )
        );
        if case < 2 {
            assert!(a.is_err());
            assert!(b.is_err());
        } else {
            let a = a.unwrap().communicator(0);
            let b = b.unwrap().communicator(0);
            let (x, y) = tokio::join!(
                a.execute(
                    Operation::Broadcast {
                        root: 0,
                        algorithm: Algorithm::Ring
                    },
                    vec![tensor(&[1.0])],
                    &opts
                ),
                b.execute(
                    Operation::Broadcast {
                        root: 0,
                        algorithm: Algorithm::Ring
                    },
                    vec![tensor(&[1.0])],
                    &opts
                )
            );
            assert!(x.is_err());
            assert!(y.is_err());
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reductions_support_every_portable_scalar_type() {
    let _fixture = NETWORK_FIXTURE.lock().await;
    let group = fixture(3);
    let mut tasks = vec![];
    for rank in 0..3 {
        let group = group.clone();
        tasks.push(tokio::spawn(async move {
            let group = join(group, rank).await;
            let comm = group.communicator(50);
            let opts = options();
            for dtype in [
                DType::I8,
                DType::U8,
                DType::I16,
                DType::U16,
                DType::I32,
                DType::U32,
                DType::I64,
                DType::U64,
                DType::F32,
                DType::F64,
            ] {
                let bytes = match dtype {
                    DType::F32 => ((rank + 1) as f32).to_le_bytes().to_vec(),
                    DType::F64 => ((rank + 1) as f64).to_le_bytes().to_vec(),
                    _ => {
                        let mut bytes = vec![0; dtype.width()];
                        bytes[0] = (rank + 1) as u8;
                        bytes
                    }
                };
                let input = Tensor::new(dtype, vec![1, 1], bytes, Endian::Little).unwrap();
                let output = comm
                    .execute(
                        Operation::AllReduce {
                            reduction: Reduction::Sum,
                            algorithm: Algorithm::Ring,
                        },
                        vec![input],
                        &opts,
                    )
                    .await
                    .unwrap();
                let expected = match dtype {
                    DType::F32 => 6f32.to_le_bytes().to_vec(),
                    DType::F64 => 6f64.to_le_bytes().to_vec(),
                    _ => {
                        let mut bytes = vec![0; dtype.width()];
                        bytes[0] = 6;
                        bytes
                    }
                };
                assert_eq!(output[0].bytes(), expected);
                assert_eq!(output[0].layout().shape, vec![1, 1]);
            }
            group.close(&opts).await.unwrap();
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unmatched_message_flood_aborts_instead_of_growing_without_bound() {
    let _fixture = NETWORK_FIXTURE.lock().await;
    let manifest = fixture(2);
    let (left, right) = tokio::join!(join(manifest.clone(), 0), join(manifest, 1));
    let a = left.communicator(0);
    let b = right.communicator(0);
    let opts = options();
    let send = async {
        for tag in 0..1024 {
            a.send(1, tag, &tensor(&[1.0]), &opts).await?;
        }
        a.receive(1, 0, &opts).await.map(|_| ())
    };
    let receive = b.receive(0, u64::MAX, &opts);
    let (sent, received) = tokio::time::timeout(Duration::from_secs(2), async {
        tokio::join!(send, receive)
    })
    .await
    .unwrap();
    assert!(sent.is_err());
    assert!(received.is_err());
}

#[test]
fn independent_runtimes_can_exit_immediately_after_graceful_close() {
    let _fixture = NETWORK_FIXTURE.blocking_lock();
    for _ in 0..16 {
        let group = fixture(2);
        let ranks: Vec<_> = (0..2)
            .map(|rank| {
                let group = group.clone();
                std::thread::spawn(move || {
                    let runtime = tokio::runtime::Builder::new_multi_thread()
                        .worker_threads(2)
                        .enable_all()
                        .build()
                        .unwrap();
                    runtime.block_on(async {
                        let worker = join(group, rank).await;
                        worker.close(&options()).await.unwrap();
                    });
                    // Tear down this rank's scheduler and sockets immediately, as
                    // a short-lived C or Python process does after finish().
                    drop(runtime);
                })
            })
            .collect();
        for rank in ranks {
            rank.join().unwrap();
        }
    }
}
