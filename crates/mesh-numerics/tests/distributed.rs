use mesh_collective::{BoundListeners, Group, Member, Options, Reduction, WorkerGroup};
use mesh_numerics::*;
use std::{
    net::TcpListener,
    sync::{Arc, Mutex},
    time::Duration,
};
struct TestGroup {
    manifest: Group,
    listeners: Mutex<Vec<Option<BoundListeners>>>,
}
impl TestGroup {
    async fn join(&self, rank: usize, token: &str, options: &Options) -> WorkerGroup {
        let listeners = self.listeners.lock().unwrap()[rank].take().unwrap();
        WorkerGroup::join_with_listeners(
            self.manifest.clone(),
            &format!("rank-{rank}"),
            "session",
            token,
            None,
            options,
            listeners,
        )
        .await
        .unwrap()
    }
}
fn group(n: usize) -> Arc<TestGroup> {
    let mut ports: Vec<_> = (0..=n)
        .map(|_| TcpListener::bind("127.0.0.1:0").unwrap())
        .collect();
    let manifest = Group {
        version: 1,
        id: "numerical-tests".into(),
        epoch: ports[n].local_addr().unwrap().to_string(),
        control_address: ports[n].local_addr().unwrap(),
        members: (0..n)
            .map(|r| Member {
                worker_id: format!("rank-{r}"),
                session: "session".into(),
                data_address: ports[r].local_addr().unwrap(),
                domain: format!("host-{}", r / 2),
                architecture: std::env::consts::ARCH.into(),
            })
            .collect(),
    };
    let into_async = |socket: TcpListener| {
        socket.set_nonblocking(true).unwrap();
        tokio::net::TcpListener::from_std(socket).unwrap()
    };
    let mut control = Some(into_async(ports.pop().unwrap()));
    let listeners = ports
        .into_iter()
        .enumerate()
        .map(|(rank, data)| {
            Some(BoundListeners {
                data: into_async(data),
                control: if rank == 0 { control.take() } else { None },
            })
        })
        .collect();
    Arc::new(TestGroup {
        manifest,
        listeners: Mutex::new(listeners),
    })
}
async fn context(g: Arc<TestGroup>, rank: usize, chunk: usize, overlap: bool) -> NumericalContext {
    let options = Options {
        timeout: Duration::from_secs(20),
        ..Options::default()
    };
    let group = g.join(rank, &"a".repeat(64), &options).await;
    NumericalContext::new(
        group,
        100,
        Capacity {
            weight: (rank + 1) as f64,
            memory_bytes: 256 * 1024 * 1024,
            basis: "test declared capacity".into(),
        },
        Arc::new(HostAllocator),
        options,
        Tuning {
            chunk_elements: chunk,
            panel_width: 3,
            overlap,
            ..Tuning::default()
        },
    )
    .await
    .unwrap()
}
fn close(a: &[f64], b: &[f64], tol: f64) {
    assert_eq!(a.len(), b.len());
    for (a, b) in a.iter().zip(b) {
        assert!(
            (a - b).abs() <= tol * (1.0 + b.abs()),
            "{a} differs from {b}"
        );
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn arrays_layouts_operations_and_summa_on_uneven_groups() {
    for n in [1, 2, 3, 4] {
        let manifest = group(n);
        let mut tasks = vec![];
        for rank in 0..n {
            let manifest = manifest.clone();
            tasks.push(tokio::spawn(async move {
                let ctx = context(manifest, rank, 5, true).await;
                for p in [Precision::F64, Precision::F32, Precision::Mixed] {
                    let plan = ctx.plan(vec![3, 2, 4], 0, p).unwrap();
                    let a = ctx
                        .from_function(plan.clone(), p, |i| i as f64 / 8.0 - 1.0)
                        .await
                        .unwrap();
                    let expected: Vec<_> = (0..24).map(|i| p.store(i as f64 / 8.0 - 1.0)).collect();
                    close(&ctx.materialize(&a).await.unwrap(), &expected, 0.0);
                    let tile = plan.tiled(vec![3, 2, 4], vec![2, 1, 3], p).unwrap();
                    let b = ctx.repartition(&a, tile).await.unwrap();
                    close(&ctx.materialize(&b).await.unwrap(), &expected, 0.0);
                    let transposed = ctx.permute_axes(&b, &[2, 0, 1]).await.unwrap();
                    let actual = ctx.materialize(&transposed).await.unwrap();
                    for i in 0..4 {
                        for j in 0..3 {
                            for k in 0..2 {
                                assert_eq!(
                                    actual[(i * 3 + j) * 2 + k],
                                    expected[(j * 2 + k) * 4 + i]
                                );
                            }
                        }
                    }
                    let output = ctx.axpby(2.0, &a, -1.0, &b).await.unwrap();
                    close(&ctx.materialize(&output).await.unwrap(), &expected, 0.0);
                    let sum = ctx.reduce(&a, Reduction::Sum).await.unwrap().unwrap();
                    assert!((sum - expected.iter().sum::<f64>()).abs() < 1e-5);
                    let norm = ctx.norm(&a, Norm::L2).await.unwrap();
                    assert!(
                        (norm - expected.iter().map(|x| x * x).sum::<f64>().sqrt()).abs() < 1e-5
                    );
                    let v = ctx
                        .from_function(ctx.plan(vec![11], 0, p).unwrap(), p, |i| {
                            (i + 1) as f64 / 8.0
                        })
                        .await
                        .unwrap()
                        .vector()
                        .unwrap();
                    let dot = ctx.dot(&v, &v).await.unwrap();
                    assert!(
                        (dot - (1..=11).map(|i| (i as f64 / 8.0).powi(2)).sum::<f64>()).abs()
                            < 1e-5
                    );
                    let a = ctx
                        .from_function(ctx.plan(vec![5, 7], 0, p).unwrap(), p, |i| {
                            ((i * 7 % 23) as f64 - 10.0) / 16.0
                        })
                        .await
                        .unwrap()
                        .matrix()
                        .unwrap();
                    let b = ctx
                        .from_function(ctx.tiled_plan(vec![7, 6], vec![2, 3], p).unwrap(), p, |i| {
                            ((i * 11 % 29) as f64 - 14.0) / 16.0
                        })
                        .await
                        .unwrap();
                    let result = ctx.matmul(&a, &b).await.unwrap();
                    let a0 = ctx.materialize(&a).await.unwrap();
                    let b0 = ctx.materialize(&b).await.unwrap();
                    let reference = serial::matmul(&a0, &b0, [5, 7, 6], p).unwrap();
                    close(&ctx.materialize(&result).await.unwrap(), &reference, 0.0);
                    let stats = ctx.metrics();
                    if n == 1 {
                        assert_eq!(stats.sent_frames, 0);
                    }
                    let t = ctx.transpose(&a).await.unwrap();
                    let data = ctx.materialize(&t).await.unwrap();
                    for i in 0..7 {
                        for j in 0..5 {
                            assert_eq!(data[i * 5 + j], a0[j * 7 + i]);
                        }
                    }
                    let x = ctx
                        .from_function(ctx.plan(vec![7], 0, p).unwrap(), p, |i| i as f64 / 8.0)
                        .await
                        .unwrap();
                    let result = ctx.matvec(&a, &x).await.unwrap();
                    let xv = ctx.materialize(&x).await.unwrap();
                    close(
                        &ctx.materialize(&result).await.unwrap(),
                        &serial::matvec(&a0, &xv, 5, p).unwrap(),
                        1e-6,
                    );
                    let empty = ctx
                        .from_function(ctx.plan(vec![0], 0, p).unwrap(), p, |_| 1.0)
                        .await
                        .unwrap();
                    assert_eq!(ctx.norm(&empty, Norm::L2).await.unwrap(), 0.0);
                    assert_eq!(ctx.reduce(&empty, Reduction::Min).await.unwrap(), None);
                }
                ctx.close().await.unwrap();
            }));
        }
        for task in tasks {
            task.await.unwrap();
        }
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn iterative_solvers_sampling_histogram_nbody_and_adaptation() {
    for n in [1, 3, 4] {
        let manifest = group(n);
        let mut tasks = vec![];
        for rank in 0..n {
            let manifest = manifest.clone();
            tasks.push(tokio::spawn(async move {
                let ctx = context(manifest, rank, 8, false).await;
                let p = Precision::F64;
                let size = 9;
                let a = ctx
                    .from_function(ctx.plan(vec![size, size], 0, p).unwrap(), p, move |i| {
                        let (r, c) = (i / size, i % size);
                        if r == c {
                            4.0
                        } else if r.abs_diff(c) == 1 {
                            -1.0
                        } else {
                            0.0
                        }
                    })
                    .await
                    .unwrap();
                let b = ctx
                    .from_function(ctx.plan(vec![size], 0, p).unwrap(), p, move |i| {
                        if i == 0 || i == size - 1 { 3.0 } else { 2.0 }
                    })
                    .await
                    .unwrap();
                let config = SolverConfig {
                    rtol: 1e-11,
                    max_iterations: 100,
                    ..SolverConfig::default()
                };
                let cg = ctx.conjugate_gradient(&a, &b, None, &config).await.unwrap();
                assert_eq!(cg.status, SolverStatus::Converged);
                assert!(*cg.residual_norms.last().unwrap() <= cg.tolerance);
                close(
                    &ctx.materialize(&cg.solution).await.unwrap(),
                    &vec![1.0; size],
                    1e-10,
                );
                for sweeps in [1, 3] {
                    let result = ctx
                        .jacobi(
                            &a,
                            &b,
                            None,
                            &SolverConfig {
                                local_sweeps: sweeps,
                                ..config.clone()
                            },
                        )
                        .await
                        .unwrap();
                    assert_eq!(result.status, SolverStatus::Converged);
                    assert!(*result.residual_norms.last().unwrap() <= result.tolerance);
                    close(
                        &ctx.materialize(&result.solution).await.unwrap(),
                        &vec![1.0; size],
                        1e-10,
                    );
                }
                let stopped = ctx
                    .conjugate_gradient(
                        &a,
                        &b,
                        None,
                        &SolverConfig {
                            max_iterations: 0,
                            ..config.clone()
                        },
                    )
                    .await
                    .unwrap();
                assert_eq!(stopped.status, SolverStatus::IterationLimit);
                let indefinite = ctx
                    .from_function(ctx.plan(vec![2, 2], 0, p).unwrap(), p, |i| {
                        if i == 0 || i == 3 { -1.0 } else { 0.0 }
                    })
                    .await
                    .unwrap();
                let rhs = ctx
                    .from_function(ctx.plan(vec![2], 0, p).unwrap(), p, |_| 1.0)
                    .await
                    .unwrap();
                let result = ctx
                    .conjugate_gradient(&indefinite, &rhs, None, &config)
                    .await
                    .unwrap();
                assert_eq!(result.status, SolverStatus::NonPositiveCurvature);
                let sample = ctx.monte_carlo(10001, 7).await.unwrap();
                assert_eq!(sample.hits, serial::monte_carlo(10001, 7).unwrap());
                assert_eq!(sample.local_samples.iter().sum::<usize>(), 10001);
                let hist = ctx.histogram(&b, &[0.0, 2.0, 3.0]).await.unwrap();
                assert_eq!(hist.counts, vec![0, size as u64]);
                assert_eq!(hist.underflow + hist.overflow, 0);
                let positions = ctx
                    .from_function(ctx.plan(vec![5, 3], 0, p).unwrap(), p, |i| {
                        (i + 1) as f64 / 16.0
                    })
                    .await
                    .unwrap();
                let masses = ctx
                    .from_function(ctx.plan(vec![5], 0, p).unwrap(), p, |i| (i + 1) as f64)
                    .await
                    .unwrap();
                let forces = ctx.nbody(&positions, &masses, 1.0, 0.01).await.unwrap();
                let pv = ctx.materialize(&positions).await.unwrap();
                let mv = ctx.materialize(&masses).await.unwrap();
                close(
                    &ctx.materialize(&forces).await.unwrap(),
                    &serial::nbody(&pv, &mv, 1.0, 0.01, p).unwrap(),
                    1e-12,
                );
                let mut v = ctx
                    .from_function(ctx.plan(vec![101], 0, p).unwrap(), p, |i| i as f64)
                    .await
                    .unwrap();
                let observations: Vec<_> = (0..n)
                    .map(|r| Some(if r == 0 { 100.0 } else { 1.0 }))
                    .collect();
                let report = ctx
                    .rebalance(
                        &mut v,
                        &observations,
                        &RebalancePolicy {
                            smoothing: 1.0,
                            min_improvement: 0.0,
                            max_migration_fraction: 1.0,
                        },
                    )
                    .await
                    .unwrap();
                if n > 1 {
                    assert!(report.applied);
                }
                close(
                    &ctx.materialize(&v).await.unwrap(),
                    &(0..101).map(|i| i as f64).collect::<Vec<_>>(),
                    0.0,
                );
                ctx.close().await.unwrap();
            }));
        }
        for task in tasks {
            task.await.unwrap();
        }
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn invalid_numerics_abort_every_participant() {
    let manifest = group(2);
    let ready = Arc::new(tokio::sync::Barrier::new(2));
    let mut tasks = vec![];
    for rank in 0..2 {
        let manifest = manifest.clone();
        let ready = ready.clone();
        tasks.push(tokio::spawn(async move {
            let ctx = context(manifest, rank, 16, false).await;
            let a = ctx
                .from_function(
                    ctx.plan(vec![4], 0, Precision::F64).unwrap(),
                    Precision::F64,
                    |_| 1.0,
                )
                .await
                .unwrap();
            ready.wait().await;
            let result = ctx
                .histogram(&a, if rank == 0 { &[0.0, 1.0] } else { &[0.0, 2.0] })
                .await;
            assert!(result.is_err());
        }));
    }
    for task in tasks {
        tokio::time::timeout(Duration::from_secs(3), task)
            .await
            .unwrap()
            .unwrap();
    }
}
#[test]
fn weighted_memory_admission_precision_and_layout_failures() {
    let caps = vec![
        Capacity {
            weight: 9.0,
            memory_bytes: 16,
            basis: "measured-test".into(),
        },
        Capacity {
            weight: 1.0,
            memory_bytes: 1024,
            basis: "measured-test".into(),
        },
    ];
    assert_eq!(weighted_counts(10, &caps, 8).unwrap(), vec![2, 8]);
    assert!(weighted_counts(1000, &caps, 8).is_err());
    let mut invalid = caps.clone();
    invalid[0].weight = f64::NAN;
    assert!(weighted_counts(1, &invalid, 8).is_err());
    assert!(elements(&[usize::MAX, 2]).is_err());
    assert!(Precision::F32.encode(&[1e100]).is_err());
    let p = PartitionPlan {
        version: 1,
        group_digest: "test".into(),
        owners: vec![
            Owner {
                worker_id: "a".into(),
                session: "b".into(),
            },
            Owner {
                worker_id: "c".into(),
                session: "d".into(),
            },
        ],
        shape: vec![2],
        layout: Layout::Block { axis: 0 },
        capacities: caps,
        shards: vec![
            Shard {
                owner: 0,
                origin: vec![0],
                shape: vec![2],
            },
            Shard {
                owner: 1,
                origin: vec![1],
                shape: vec![1],
            },
        ],
    };
    assert!(p.validate(Precision::F64).is_err());
}
#[cfg(all(feature = "metal", target_os = "macos"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn metal_resident_numerical_partitions_round_trip() {
    let g = group(1);
    let opts = Options::default();
    let worker = g.join(0, &"b".repeat(64), &opts).await;
    let ctx = NumericalContext::new(
        worker,
        50,
        Capacity {
            weight: 1.0,
            memory_bytes: 256 * 1024 * 1024,
            basis: "CPU numerical staging test".into(),
        },
        Arc::new(MetalAllocator),
        opts,
        Tuning::default(),
    )
    .await
    .unwrap();
    let a = ctx
        .from_function(
            ctx.plan(vec![8], 0, Precision::F64).unwrap(),
            Precision::F64,
            |i| i as f64,
        )
        .await
        .unwrap();
    assert_eq!(
        a.local_partitions()[0].buffer.backend(),
        "metal-private-blit-v1"
    );
    let b = ctx.axpby(2.0, &a, 3.0, &a).await.unwrap();
    close(
        &ctx.materialize(&b).await.unwrap(),
        &(0..8).map(|i| i as f64 * 5.0).collect::<Vec<_>>(),
        0.0,
    );
    ctx.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn zero_weight_workers_empty_inner_dimensions_and_scaled_norms() {
    let manifest = group(4);
    let mut tasks = vec![];
    for rank in 0..4 {
        let g = manifest.clone();
        tasks.push(tokio::spawn(async move {
            let options = Options::default();
            let worker = g.join(rank, &"c".repeat(64), &options).await;
            let mut ctx = NumericalContext::new(
                worker,
                200,
                Capacity {
                    weight: if rank == 0 || rank == 3 { 1.0 } else { 0.0 },
                    memory_bytes: 128 * 1024 * 1024,
                    basis: "declared heterogeneous capacity".into(),
                },
                Arc::new(HostAllocator),
                options,
                Tuning {
                    panel_width: 1,
                    ..Tuning::default()
                },
            )
            .await
            .unwrap();
            let p = Precision::F64;
            let a = ctx
                .from_function(ctx.plan(vec![3, 2], 0, p).unwrap(), p, |i| (i + 1) as f64)
                .await
                .unwrap();
            let b = ctx
                .from_function(ctx.plan(vec![2, 4], 0, p).unwrap(), p, |i| (i + 2) as f64)
                .await
                .unwrap();
            let c = ctx.matmul(&a, &b).await.unwrap();
            close(
                &ctx.materialize(&c).await.unwrap(),
                &serial::matmul(
                    &(1..=6).map(|i| i as f64).collect::<Vec<_>>(),
                    &(2..=9).map(|i| i as f64).collect::<Vec<_>>(),
                    [3, 2, 4],
                    p,
                )
                .unwrap(),
                0.0,
            );
            let a = ctx
                .from_function(ctx.plan(vec![3, 0], 0, p).unwrap(), p, |_| 0.0)
                .await
                .unwrap();
            let b = ctx
                .from_function(ctx.plan(vec![0, 2], 0, p).unwrap(), p, |_| 0.0)
                .await
                .unwrap();
            let c = ctx.matmul(&a, &b).await.unwrap();
            assert_eq!(ctx.materialize(&c).await.unwrap(), vec![0.0; 6]);
            let large = ctx
                .from_function(ctx.plan(vec![2], 0, p).unwrap(), p, |_| 1e308)
                .await
                .unwrap();
            let norm = ctx.norm(&large, Norm::L2).await.unwrap();
            assert!(norm.is_finite());
            assert!((norm / 1e308 - 2f64.sqrt()).abs() < 1e-14);
            let scalar = ctx
                .from_function(ctx.tiled_plan(vec![], vec![], p).unwrap(), p, |_| 2.5)
                .await
                .unwrap();
            assert_eq!(ctx.materialize(&scalar).await.unwrap(), vec![2.5]);
            let mut capacities = ctx.capacities().to_vec();
            for c in &mut capacities {
                c.weight = 1.0;
            }
            ctx.update_capacities(capacities).await.unwrap();
            assert_eq!(
                ctx.plan(vec![8], 0, p)
                    .unwrap()
                    .shards
                    .iter()
                    .map(|s| s.shape[0])
                    .collect::<Vec<_>>(),
                vec![2; 4]
            );
            ctx.close().await.unwrap();
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dropped_compute_future_aborts_peers_and_cancels_kernels() {
    let manifest = group(2);
    let (left, right) = tokio::join!(
        context(manifest.clone(), 0, 32, false),
        context(manifest, 1, 32, false)
    );
    let left = Arc::new(left);
    let right = Arc::new(right);
    let a = left.clone();
    let b = right.clone();
    let first = tokio::spawn(async move { a.monte_carlo(1_000_000_000, 7).await });
    let second = tokio::spawn(async move { b.monte_carlo(1_000_000_000, 7).await });
    tokio::time::sleep(Duration::from_millis(30)).await;
    first.abort();
    let _ = first.await;
    assert!(
        tokio::time::timeout(Duration::from_secs(2), second)
            .await
            .unwrap()
            .unwrap()
            .is_err()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn explicit_cancellation_and_missing_participant_deadline_abort_epoch() {
    for cancel in [true, false] {
        let manifest = group(2);
        let options = Options {
            timeout: Duration::from_secs(3),
            ..Options::default()
        };
        let make = |rank| {
            let g = manifest.clone();
            let options = options.clone();
            async move {
                let worker = g.join(rank, &"d".repeat(64), &options).await;
                NumericalContext::new(
                    worker,
                    300,
                    Capacity {
                        weight: 1.0,
                        memory_bytes: 1024 * 1024,
                        basis: "failure test".into(),
                    },
                    Arc::new(HostAllocator),
                    options,
                    Tuning::default(),
                )
                .await
                .unwrap()
            }
        };
        let (left, right) = tokio::join!(make(0), make(1));
        if cancel {
            options.cancellation.cancel();
        }
        // Keep the other context alive but omit its participation. Admission is
        // already complete on both sides, so this exercises the operation deadline.
        assert!(
            tokio::time::timeout(Duration::from_secs(5), left.barrier())
                .await
                .unwrap()
                .is_err()
        );
        assert!(
            tokio::time::timeout(Duration::from_secs(2), right.barrier())
                .await
                .unwrap()
                .is_err()
        );
    }
}
