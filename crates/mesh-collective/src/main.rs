use anyhow::{Result, ensure};
use mesh_collective::*;
use serde::Deserialize;
use serde_json::json;
use std::{
    env, fs,
    hint::black_box,
    time::{Duration, Instant},
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Case {
    operation: Operation,
    elements: usize,
    iterations: usize,
    warmup: usize,
    #[serde(default)]
    metal: bool,
}
fn security() -> Result<Option<Security>> {
    match (
        env::var("MESH_COLLECTIVE_CA"),
        env::var("MESH_COLLECTIVE_CERT"),
        env::var("MESH_COLLECTIVE_KEY"),
    ) {
        (Err(_), Err(_), Err(_)) => Ok(None),
        (Ok(ca), Ok(cert), Ok(key)) => Ok(Some(Security::mutual_tls(
            &fs::read(ca)?,
            &fs::read(cert)?,
            &fs::read(key)?,
            env::var("MESH_COLLECTIVE_SERVER_NAME").unwrap_or_else(|_| "mesh-collective".into()),
        )?)),
        _ => anyhow::bail!(
            "set all of MESH_COLLECTIVE_CA, MESH_COLLECTIVE_CERT, MESH_COLLECTIVE_KEY"
        ),
    }
}
fn tensor(value: f64, count: usize) -> Result<Tensor> {
    Tensor::from_f64(&vec![value; count])
}
fn inputs(case: &Case, rank: usize, size: usize) -> Result<Vec<Tensor>> {
    match case.operation {
        Operation::Barrier => Ok(vec![]),
        Operation::Scatter { root } if rank == root => (0..size)
            .map(|i| tensor((i + 1) as f64, case.elements))
            .collect(),
        Operation::AllToAll => (0..size)
            .map(|destination| tensor((1000 * rank + destination) as f64, case.elements))
            .collect(),
        _ => Ok(vec![tensor((rank + 1) as f64, case.elements)?]),
    }
}
fn verify(case: &Case, rank: usize, size: usize, output: &[Tensor]) -> Result<()> {
    let expected: Vec<f64> = match case.operation {
        Operation::Barrier => vec![],
        Operation::Broadcast { root, .. } => vec![(root + 1) as f64],
        Operation::Scatter { .. } => vec![(rank + 1) as f64],
        Operation::Gather { root } => {
            if rank == root {
                (1..=size).map(|i| i as f64).collect()
            } else {
                vec![]
            }
        }
        Operation::AllGather { .. } => (1..=size).map(|i| i as f64).collect(),
        Operation::Reduce { root, .. } if rank != root => vec![],
        Operation::Reduce { reduction, .. } | Operation::AllReduce { reduction, .. } => {
            vec![match reduction {
                Reduction::Sum => (size * (size + 1) / 2) as f64,
                Reduction::Product => (1..=size).map(|i| i as f64).product(),
                Reduction::Min => 1.0,
                Reduction::Max => size as f64,
            }]
        }
        Operation::AllToAll => (0..size)
            .map(|source| (source * 1000 + rank) as f64)
            .collect(),
    };
    ensure!(output.len() == expected.len(), "incorrect output count");
    for (t, value) in output.iter().zip(expected) {
        ensure!(
            t.layout()
                == &Layout {
                    dtype: DType::F64,
                    shape: vec![case.elements as u64]
                },
            "incorrect output layout"
        );
        ensure!(
            t.as_f64()?.iter().all(|&x| x == value),
            "incorrect collective result"
        );
    }
    Ok(())
}
fn percentile(samples: &[u64], p: usize) -> u64 {
    let mut sorted = samples.to_vec();
    sorted.sort_unstable();
    sorted[(sorted.len() - 1) * p / 100]
}

fn main() -> Result<()> {
    let args: Vec<_> = env::args().collect();
    if args.len() == 2 && args[1] == "--help" {
        println!(
            "Usage: mesh-collective MANIFEST.json RANK PLAN.json\nSet MESH_GROUP_TOKEN to a fresh 64-hex group capability.\nLAN requires MESH_COLLECTIVE_CA, MESH_COLLECTIVE_CERT, MESH_COLLECTIVE_KEY.\nOptional: MESH_COLLECTIVE_TIMEOUT_MS (default 30000), MESH_COLLECTIVE_SERVER_NAME."
        );
        return Ok(());
    }
    ensure!(
        args.len() == 4,
        "usage: mesh-collective MANIFEST.json RANK PLAN.json (or --help)"
    );
    // All configuration file reads and environment discovery precede Tokio.
    let manifest: Group = serde_json::from_slice(&fs::read(&args[1])?)?;
    manifest.validate()?;
    let rank: usize = args[2].parse()?;
    ensure!(rank < manifest.members.len(), "invalid rank");
    let plan: Vec<Case> = serde_json::from_slice(&fs::read(&args[3])?)?;
    ensure!(
        !plan.is_empty() && plan.len() <= 1024,
        "plan must contain 1..=1024 cases"
    );
    for case in &plan {
        ensure!(
            case.iterations > 0 && case.iterations <= 100000 && case.warmup <= 10000,
            "invalid iteration count"
        );
        ensure!(
            case.elements <= 8 * 1024 * 1024,
            "case exceeds tensor limit"
        );
        if !matches!(
            case.operation,
            Operation::Barrier | Operation::Broadcast { .. }
        ) {
            ensure!(
                case.elements
                    .checked_mul(8)
                    .and_then(|bytes| bytes.checked_mul(manifest.members.len()))
                    .is_some_and(|bytes| bytes <= 64 * 1024 * 1024),
                "aggregate case exceeds 64 MiB limit"
            );
        }
    }
    let token = env::var("MESH_GROUP_TOKEN")?;
    let security = security()?;
    let timeout = env::var("MESH_COLLECTIVE_TIMEOUT_MS")
        .unwrap_or_else(|_| "30000".into())
        .parse::<u64>()?;
    ensure!((1..=3600000).contains(&timeout), "invalid timeout");
    let opts = Options {
        timeout: Duration::from_millis(timeout),
        ..Options::default()
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?;
    runtime.block_on(async move {
        let member = &manifest.members[rank];
        let group = WorkerGroup::join(
            manifest.clone(),
            &member.worker_id,
            &member.session,
            &token,
            security,
            &opts,
        )
        .await?;
        let comm = group.communicator(1);
        for (case_index, case) in plan.iter().enumerate() {
            let input = inputs(case, rank, group.size())?;
            let mut serialization = vec![];
            for _ in 0..case.iterations.min(100) {
                let start = Instant::now();
                for tensor in &input {
                    let encoded = black_box(tensor.encode()?);
                    black_box(Tensor::decode(&encoded)?);
                }
                serialization.push(start.elapsed().as_nanos() as u64);
            }
            let mut samples = vec![];
            #[cfg(all(feature = "metal", target_os = "macos"))]
            let mut staging: Vec<u64> = Vec::new();
            #[cfg(not(all(feature = "metal", target_os = "macos")))]
            let staging: Vec<u64> = Vec::new();
            for iteration in 0..case.warmup + case.iterations {
                comm.execute(Operation::Barrier, vec![], &opts).await?;
                let prepared = input.clone(); // Caller allocation/copies excluded from collective time.
                if case.metal {
                    #[cfg(all(feature = "metal", target_os = "macos"))]
                    {
                        let Operation::AllReduce {
                            reduction,
                            algorithm,
                        } = case.operation
                        else {
                            anyhow::bail!("device benchmark supports all-reduce only");
                        };
                        let initial = prepared[0].clone();
                        let mut device =
                            tokio::task::spawn_blocking(move || metal::MetalStaging::new(&initial))
                                .await??;
                        let start = Instant::now();
                        device = comm
                            .all_reduce_device(device, reduction, algorithm, &opts)
                            .await?;
                        let elapsed = start.elapsed().as_nanos() as u64;
                        let (mut device, output) = tokio::task::spawn_blocking(move || {
                            let output = device.download()?;
                            Ok::<_, anyhow::Error>((device, output))
                        })
                        .await??;
                        verify(case, rank, group.size(), std::slice::from_ref(&output))?;
                        let stage_start = Instant::now();
                        let host = device.download()?;
                        device.upload(&host)?;
                        let stage_elapsed = stage_start.elapsed().as_nanos() as u64;
                        if iteration >= case.warmup {
                            samples.push(elapsed);
                            staging.push(stage_elapsed);
                        }
                    }
                    #[cfg(not(all(feature = "metal", target_os = "macos")))]
                    {
                        anyhow::bail!("Metal staging requires macOS and --features metal");
                    }
                } else {
                    let start = Instant::now();
                    let output = comm
                        .execute(case.operation.clone(), prepared, &opts)
                        .await?;
                    let elapsed = start.elapsed().as_nanos() as u64;
                    verify(case, rank, group.size(), &output)?;
                    if iteration >= case.warmup {
                        samples.push(elapsed);
                    }
                }
            }
            println!(
                "{}",
                json!({"schema_version":1,"case":case_index,"rank":rank,"group_digest":manifest.digest()?,"architecture":env::consts::ARCH,"os":env::consts::OS,"operation":case.operation,"elements":case.elements,"input_bytes_per_block":case.elements*8,"ranks":group.size(),"iterations":case.iterations,"warmup":case.warmup,"metal":case.metal,"samples_ns":samples,"p50_ns":percentile(&samples,50),"p95_ns":percentile(&samples,95),"effective_input_bytes_per_second":if matches!(case.operation,Operation::Barrier){0.0}else{case.elements as f64*8.0/(percentile(&samples,50) as f64/1e9)},"encode_decode_samples_ns":serialization,"device_download_upload_samples_ns":staging,"correct":true})
            );
        }
        group.close(&opts).await?;
        Ok(())
    })
}
