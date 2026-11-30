use anyhow::{Result, ensure};
use mesh_collective::{Group, Options, Security, WorkerGroup};
use mesh_numerics::{
    workload::{Case, DenseInput, Workload},
    *,
};
use serde_json::json;
use std::{
    env, fs,
    hint::black_box,
    sync::Arc,
    time::{Duration, Instant},
};
fn percentile(values: &[u64], p: usize) -> u64 {
    let mut v = values.to_vec();
    v.sort_unstable();
    v[(v.len() - 1) * p / 100]
}
fn tls() -> Result<Option<Security>> {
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
        _ => anyhow::bail!("set all collective CA/certificate/key paths"),
    }
}
fn allocator() -> Result<Arc<dyn BufferAllocator>> {
    match env::var("MESH_NUMERICS_MEMORY")
        .unwrap_or_else(|_| "host".into())
        .as_str()
    {
        "host" => Ok(Arc::new(HostAllocator)),
        "metal" => {
            #[cfg(all(feature = "metal", target_os = "macos"))]
            {
                Ok(Arc::new(MetalAllocator))
            }
            #[cfg(not(all(feature = "metal", target_os = "macos")))]
            {
                anyhow::bail!("Metal partitions require macOS and --features metal")
            }
        }
        name => anyhow::bail!("unsupported local numerical allocator: {name}"),
    }
}
fn calibrate(case: &Case, memory: u64, rank: usize) -> Result<Capacity> {
    if let Some(weights) = &case.weights {
        ensure!(rank < weights.len(), "weight list omits rank");
        let c = Capacity {
            weight: weights[rank],
            memory_bytes: memory,
            basis: "operator-declared workload throughput weight".into(),
        };
        c.validate()?;
        return Ok(c);
    }
    let mut probe = case.clone();
    probe.size = match case.operation {
        Workload::Matmul => 48,
        Workload::Matvec | Workload::Transpose | Workload::Cg | Workload::Jacobi => 32,
        Workload::Nbody => 64,
        Workload::MonteCarlo => 100000,
        _ => 32768,
    };
    probe.solver.max_iterations = 10;
    let input = DenseInput::prepare(&probe);
    let mut samples = vec![];
    for _ in 0..5 {
        let start = Instant::now();
        black_box(input.run(&probe)?);
        samples.push(start.elapsed().as_nanos() as u64);
    }
    let ns = percentile(&samples, 50).max(1);
    Ok(Capacity {
        weight: 1e9 / ns as f64,
        memory_bytes: memory,
        basis: format!(
            "CPU {:?} {:?} probe n={} median_ns={} (output allocation included)",
            case.operation, case.precision, probe.size, ns
        ),
    })
}
fn main() -> Result<()> {
    let args: Vec<_> = env::args().collect();
    if args.len() == 2 && args[1] == "--help" {
        println!(
            "Usage: mesh-numerics serial PLAN.json\n       mesh-numerics distributed GROUP.json RANK PLAN.json\nDistributed mode uses MESH_GROUP_TOKEN and collective TLS environment variables.\nMESH_NUMERICS_MEMORY=host|metal; MESH_NUMERICS_TIMEOUT_MS (default 120000)."
        );
        return Ok(());
    }
    ensure!(
        (args.len() == 3 && args[1] == "serial") || (args.len() == 5 && args[1] == "distributed"),
        "see mesh-numerics --help"
    );
    let cases: Vec<Case> = serde_json::from_slice(&fs::read(args.last().unwrap())?)?;
    ensure!(
        !cases.is_empty() && cases.len() <= 1024,
        "invalid plan length"
    );
    for case in &cases {
        case.validate()?;
    }
    if args[1] == "serial" {
        for (index, case) in cases.iter().enumerate() {
            let input = DenseInput::prepare(case);
            let mut samples = vec![];
            let mut result = (vec![], json!({}));
            for iteration in 0..case.warmup + case.iterations {
                let start = Instant::now();
                result = black_box(input.run(case)?);
                if iteration >= case.warmup {
                    samples.push(start.elapsed().as_nanos() as u64);
                }
            }
            println!(
                "{}",
                json!({"schema_version":1,"mode":"serial-rust","case_index":index,"case":case,"ranks":1,"samples_ns":samples,"p50_ns":percentile(&samples,50),"p95_ns":percentile(&samples,95),"values":if case.emit_values{Some(result.0)}else{None},"details":result.1,"architecture":env::consts::ARCH})
            );
        }
        return Ok(());
    }
    // Files, process-based hardware discovery and calibration precede the async runtime.
    let group: Group = serde_json::from_slice(&fs::read(&args[2])?)?;
    group.validate()?;
    let rank: usize = args[3].parse()?;
    ensure!(rank < group.members.len(), "invalid rank");
    let hardware = mesh_hardware::Hardware::discover()?;
    let mut memory = hardware
        .available_memory_bytes
        .or(hardware.system_memory_bytes)
        .map(|n| (n / 8).clamp(64 * 1024 * 1024, 512 * 1024 * 1024))
        .unwrap_or(128 * 1024 * 1024);
    for variable in ["MESH_MEMORY_BYTES", "MESH_GPU_MEMORY_BYTES"] {
        if let Ok(value) = env::var(variable) {
            let reservation: u64 = value.parse()?;
            if reservation > 0 {
                memory = memory.min(reservation);
            }
        }
    }
    let capacities = cases
        .iter()
        .map(|c| calibrate(c, memory, rank))
        .collect::<Result<Vec<_>>>()?;
    let hardware = json!({"os":hardware.os,"architecture":hardware.arch,"cpu":hardware.cpu_model,"cpu_parallelism":hardware.cpu_parallelism.get(),"system_memory_bytes":hardware.system_memory_bytes,"available_memory_bytes":hardware.available_memory_bytes,"memory_admission_bytes":memory,"unified_memory":hardware.unified_memory});
    let token = env::var("MESH_GROUP_TOKEN")?;
    let tls = tls()?;
    let allocator = allocator()?;
    let timeout = env::var("MESH_NUMERICS_TIMEOUT_MS")
        .unwrap_or_else(|_| "120000".into())
        .parse::<u64>()?;
    ensure!(
        (1..=3600000).contains(&timeout),
        "invalid numerical timeout"
    );
    let options = Options {
        timeout: Duration::from_millis(timeout),
        ..Options::default()
    };
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?
        .block_on(distributed(
            group, rank, token, tls, allocator, options, cases, capacities, hardware,
        ))
}

#[allow(clippy::too_many_arguments)]
async fn distributed(
    group: Group,
    rank: usize,
    token: String,
    tls: Option<Security>,
    allocator: Arc<dyn BufferAllocator>,
    options: Options,
    cases: Vec<Case>,
    capacities: Vec<Capacity>,
    hardware: serde_json::Value,
) -> Result<()> {
    let member = &group.members[rank];
    let worker = WorkerGroup::join(
        group.clone(),
        &member.worker_id,
        &member.session,
        &token,
        tls,
        &options,
    )
    .await?;
    for (index, case) in cases.iter().enumerate() {
        if let Some(weights) = &case.weights {
            ensure!(
                weights.len() == worker.size(),
                "weight list differs from group size"
            );
        }
        let ctx = NumericalContext::new(
            worker.clone(),
            1000 + index as u64,
            capacities[index].clone(),
            allocator.clone(),
            options.clone(),
            case.tuning.clone(),
        )
        .await?;
        let mut prepared = workload::prepare(&ctx, case).await?;
        let mut samples = vec![];
        let mut measurements = vec![];
        let mut last = None;
        for iteration in 0..case.warmup + case.iterations {
            if case.operation == Workload::Adaptive {
                prepared = workload::prepare(&ctx, case).await?;
            }
            ctx.barrier().await?;
            let start = Instant::now();
            let output = workload::run(&ctx, case, &mut prepared).await?;
            let elapsed = start.elapsed().as_nanos() as u64;
            if iteration >= case.warmup {
                samples.push(elapsed);
                measurements.push(output.metrics.clone());
            }
            last = Some(output);
        }
        let last = last.unwrap();
        let values = if let Some(array) = &last.array {
            ctx.materialize(array).await?
        } else {
            last.values
        };
        let output_plan = last.array.as_ref().map(|a| a.plan().clone());
        let ranks=ctx.gather_records(&json!({"rank":rank,"hardware":hardware,"backend":ctx.backend(),"samples_ns":samples,"metrics":measurements})).await?;
        if rank == 0 {
            let maximum: Vec<u64> = (0..case.iterations)
                .map(|i| {
                    ranks
                        .iter()
                        .map(|r| r["samples_ns"][i].as_u64().unwrap())
                        .max()
                        .unwrap()
                })
                .collect();
            println!(
                "{}",
                json!({"schema_version":1,"mode":"distributed","case_index":index,"case":case,"ranks":ctx.size(),"group_digest":group.digest()?,"samples_ns":maximum,"p50_ns":percentile(&maximum,50),"p95_ns":percentile(&maximum,95),"rank_records":ranks,"capacities":ctx.capacities(),"output_plan":output_plan,"values":if case.emit_values{Some(values)}else{None},"details":last.details,"result_assembly_timed":false})
            );
        }
    }
    worker.close(&options).await?;
    Ok::<(), anyhow::Error>(())
}
