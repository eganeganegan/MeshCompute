use crate::engine::{self, Array, Error, Group, Object, Reply, Result};
use anyhow::{Result as AnyResult, ensure};
use mesh_client::{Connection, Task};
use mesh_collective::{
    Endian, Group as Manifest, Layout, Operation, Options, Reduction, Security, Tensor, WorkerGroup,
};
use mesh_numerics::{
    Binary, BufferAllocator, Capacity, HostAllocator, Norm, PartitionPlan, Precision, SolverConfig,
    Tuning, Unary,
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    path::PathBuf,
    sync::{Arc, atomic::AtomicBool},
    time::Duration,
};
#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
enum Request {
    Version {},
    Echo {},
    JsonData {},
    Connect {
        config: Connection,
    },
    Features {},
    Workers {},
    Submit {
        task: Task,
    },
    SubmitMany {
        tasks: Vec<Task>,
    },
    Job {
        id: u64,
    },
    WaitJob {
        id: u64,
        timeout_ms: u64,
    },
    CancelJob {
        id: u64,
    },
    Logs {
        id: u64,
    },
    Put {
        path: PathBuf,
        #[serde(default = "input_kind")]
        kind: mesh_client::artifact_kind::Kind,
    },
    Get {
        digest: String,
        path: PathBuf,
    },
    PutBytes {
        #[serde(default = "input_kind")]
        kind: mesh_client::artifact_kind::Kind,
    },
    GetBytes {
        digest: String,
    },
    Workflow {
        request: mesh_client::workflow::WorkflowRequest,
    },
    GroupJoin {
        config: GroupConfig,
    },
    GroupClose {},
    Send {
        destination: usize,
        tag: u64,
        layout: Layout,
    },
    Receive {
        source: usize,
        tag: u64,
    },
    Collective {
        operation: Operation,
        layouts: Vec<Layout>,
    },
    ArrayCreate {
        shape: Vec<usize>,
        precision: Precision,
        #[serde(default)]
        axis: usize,
        #[serde(default)]
        tile: Option<Vec<usize>>,
        #[serde(default)]
        plan: Option<PartitionPlan>,
    },
    ArrayFull {
        shape: Vec<usize>,
        precision: Precision,
        value: f64,
        #[serde(default)]
        axis: usize,
    },
    ArrayInfo {},
    ArrayLocal {},
    ArrayGather {},
    ArrayRepartition {
        plan: PartitionPlan,
    },
    ArrayCast {
        precision: Precision,
    },
    ArrayMap {
        operators: Vec<Unary>,
    },
    ArrayBinary {
        other: u64,
        operator: Binary,
    },
    ArrayAxpby {
        other: u64,
        alpha: f64,
        beta: f64,
    },
    ArrayReduce {
        reduction: Reduction,
    },
    ArrayNorm {
        norm: Norm,
    },
    ArrayDot {
        other: u64,
    },
    ArrayMatvec {
        other: u64,
    },
    ArrayMatmul {
        other: u64,
    },
    ArrayTranspose {},
    ArrayPermute {
        axes: Vec<usize>,
    },
    Cg {
        rhs: u64,
        config: SolverConfig,
    },
    Jacobi {
        rhs: u64,
        config: SolverConfig,
    },
    MonteCarlo {
        samples: usize,
        seed: u64,
    },
    Histogram {
        edges: Vec<f64>,
    },
    Nbody {
        masses: u64,
        g: f64,
        softening: f64,
    },
}
fn input_kind() -> mesh_client::artifact_kind::Kind {
    mesh_client::artifact_kind::Kind::Input
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct GroupConfig {
    manifest: Manifest,
    rank: usize,
    token: String,
    #[serde(default)]
    capacity: Option<Capacity>,
    #[serde(default)]
    tuning: Tuning,
    #[serde(default = "timeout")]
    timeout_ms: u64,
    #[serde(default = "host")]
    memory: String,
    #[serde(default)]
    tls: Option<Tls>,
}
fn timeout() -> u64 {
    30000
}
fn host() -> String {
    "host".into()
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Tls {
    ca: PathBuf,
    certificate: PathBuf,
    key: PathBuf,
    #[serde(default = "server_name")]
    server_name: String,
}
fn server_name() -> String {
    "mesh-collective".into()
}
fn client(o: &Option<Arc<Object>>) -> Result<mesh_client::Client> {
    match o.as_deref() {
        Some(Object::Client(c)) => Ok(c.clone()),
        _ => Err(Error::new(3, "operation requires a cluster handle")),
    }
}
fn group(o: &Option<Arc<Object>>) -> Result<Arc<Group>> {
    o.as_ref()
        .and_then(engine::group_for)
        .ok_or_else(|| Error::new(3, "operation requires a group or array handle"))
}
fn array(o: &Option<Arc<Object>>) -> Result<Arc<Array>> {
    match o.as_deref() {
        Some(Object::Array(a)) => Ok(a.clone()),
        _ => Err(Error::new(3, "operation requires an array handle")),
    }
}
fn other(id: u64, group: &Arc<Group>) -> Result<Arc<Array>> {
    let o = engine::object(id)?;
    let Object::Array(a) = o.as_ref() else {
        return Err(Error::new(3, "operand is not an array"));
    };
    if !Arc::ptr_eq(&a.group, group) {
        return Err(Error::new(
            2,
            "operands belong to different local group handles",
        ));
    }
    Ok(a.clone())
}
fn tensors(layouts: &[Layout], data: Vec<u8>) -> AnyResult<Vec<Tensor>> {
    let mut offset = 0;
    let mut out = vec![];
    for l in layouts {
        let n = l.byte_len()?;
        ensure!(
            n <= data.len().saturating_sub(offset),
            "tensor payload is truncated"
        );
        out.push(Tensor::new(
            l.dtype,
            l.shape.clone(),
            data[offset..offset + n].to_vec(),
            Endian::Little,
        )?);
        offset += n;
    }
    ensure!(offset == data.len(), "tensor payload has trailing bytes");
    Ok(out)
}
fn tensor_reply(tensors: Vec<Tensor>) -> Reply {
    let layouts: Vec<_> = tensors.iter().map(|t| t.layout()).collect();
    let metadata = json!({"layouts":layouts});
    Reply {
        metadata,
        data: tensors
            .iter()
            .flat_map(|t| t.bytes().iter().copied())
            .collect(),
        ..Reply::default()
    }
}
fn new_array(group: Arc<Group>, array: mesh_numerics::DistributedArray) -> Result<Reply> {
    let metadata = json!({"plan":array.plan(),"precision":array.precision()});
    engine::created(Object::Array(Arc::new(Array { group, array })), metadata)
}
pub(crate) async fn execute(
    owner: Option<Arc<Object>>,
    value: Value,
    data: Vec<u8>,
    cancel: Arc<AtomicBool>,
) -> Result<Reply> {
    execute_inner(owner, value, data, cancel)
        .await
        .map_err(Error::from)
}
async fn execute_inner(
    owner: Option<Arc<Object>>,
    value: Value,
    data: Vec<u8>,
    cancel: Arc<AtomicBool>,
) -> AnyResult<Reply> {
    let request: Request = serde_json::from_value(value)?;
    let cg = matches!(&request, Request::Cg { .. });
    let result = match request {
        Request::Version {} => Reply::json(
            json!({"abi_version":engine::ABI_VERSION,"api_major":1,"runtime_version":env!("CARGO_PKG_VERSION"),"platform":{"os":std::env::consts::OS,"arch":std::env::consts::ARCH}}),
        ),
        Request::Echo {} => Reply {
            metadata: json!({"bytes":data.len()}),
            data,
            ..Reply::default()
        },
        Request::JsonData {} => {
            tokio::task::spawn_blocking(move || -> AnyResult<Reply> {
                ensure!(data.len() <= 16 * 1024 * 1024, "JSON data exceeds 16 MiB");
                let value: Value = serde_json::from_slice(&data)?;
                validate_json_data(&value, 0)?;
                Ok(Reply {
                    metadata: json!({"format":"json-data-v1"}),
                    data: serde_json::to_vec(&value)?,
                    ..Reply::default()
                })
            })
            .await??
        }
        Request::Connect { config } => engine::created(
            Object::Client(mesh_client::Client::connect(config).await?),
            json!({}),
        )?,
        Request::Features {} => Reply::json(client(&owner)?.features().await?),
        Request::Workers {} => Reply::json(json!({"workers":client(&owner)?.workers().await?})),
        Request::Submit { task } => Reply::json(client(&owner)?.submit(task).await?),
        Request::SubmitMany { tasks } => {
            ensure!(tasks.len() <= 10000, "job array exceeds 10000 tasks");
            let c = client(&owner)?;
            let mut results = vec![];
            for task in tasks {
                results.push(match c.submit(task).await {
                    Ok(v) => v,
                    Err(e) => json!({"error":format!("{e:#}")}),
                });
            }
            Reply::json(json!({"jobs":results}))
        }
        Request::Job { id } => Reply::json(client(&owner)?.job(id).await?),
        Request::WaitJob { id, timeout_ms } => {
            Reply::json(client(&owner)?.wait(id, timeout_ms).await?)
        }
        Request::CancelJob { id } => Reply::json(client(&owner)?.cancel(id).await?),
        Request::Logs { id } => Reply::json(client(&owner)?.logs(id).await?),
        Request::Put { path, kind } => Reply::json(client(&owner)?.put(path, kind).await?),
        Request::Get { digest, path } => Reply::json(client(&owner)?.get(digest, path).await?),
        Request::PutBytes { kind } => {
            let temporary = mesh_client::cleanup::BlockingDrop::new(
                tokio::task::spawn_blocking(move || -> AnyResult<_> {
                    use std::io::Write;
                    let mut t = tempfile::NamedTempFile::new()?;
                    t.write_all(&data)?;
                    Ok(t)
                })
                .await??,
            );
            Reply::json(
                client(&owner)?
                    .put(temporary.path().to_path_buf(), kind)
                    .await?,
            )
        }
        Request::GetBytes { digest } => {
            let c = client(&owner)?;
            let status = c.artifact_status(digest.clone()).await?;
            ensure!(
                status["size"]
                    .as_u64()
                    .is_some_and(|n| n <= engine::MAX_DATA as u64),
                "artifact exceeds in-memory interface limit; download to a file"
            );
            let temporary = mesh_client::cleanup::BlockingDrop::new(
                tokio::task::spawn_blocking(tempfile::tempdir).await??,
            );
            let path = temporary.path().join("data");
            let metadata = c.get(digest, path.clone()).await?;
            let bytes = tokio::task::spawn_blocking(move || std::fs::read(path)).await??;
            ensure!(
                bytes.len() <= engine::MAX_DATA,
                "artifact exceeds in-memory interface limit"
            );
            Reply {
                metadata,
                data: bytes,
                ..Reply::default()
            }
        }
        Request::Workflow { request } => {
            Reply::json(client(&owner)?.workflow(request, cancel).await?)
        }
        Request::GroupJoin { config } => {
            ensure!(
                (1..=3600000).contains(&config.timeout_ms),
                "invalid group deadline"
            );
            config.manifest.validate()?;
            ensure!(config.rank < config.manifest.members.len(), "invalid rank");
            let options = Options {
                timeout: Duration::from_millis(config.timeout_ms),
                ..Options::default()
            };
            let security = if let Some(t) = config.tls {
                Some(
                    tokio::task::spawn_blocking(move || {
                        Security::mutual_tls(
                            &std::fs::read(t.ca)?,
                            &std::fs::read(t.certificate)?,
                            &std::fs::read(t.key)?,
                            t.server_name,
                        )
                    })
                    .await??,
                )
            } else {
                None
            };
            let allocator: Arc<dyn BufferAllocator> = match config.memory.as_str() {
                "host" => Arc::new(HostAllocator),
                "metal" => {
                    #[cfg(all(feature = "metal", target_os = "macos"))]
                    {
                        Arc::new(mesh_numerics::MetalAllocator)
                    }
                    #[cfg(not(all(feature = "metal", target_os = "macos")))]
                    {
                        anyhow::bail!("Metal allocator unsupported by this build");
                    }
                }
                _ => anyhow::bail!("unsupported local allocator"),
            };
            let capacity = if let Some(c) = config.capacity {
                c
            } else {
                tokio::task::spawn_blocking(|| -> AnyResult<_> {
                    let start = std::time::Instant::now();
                    let mut value = 0.0;
                    for i in 0..100000 {
                        value += std::hint::black_box(i as f64).sqrt();
                    }
                    std::hint::black_box(value);
                    Ok(Capacity {
                        weight: 1e9 / start.elapsed().as_nanos().max(1) as f64,
                        memory_bytes: 128 * 1024 * 1024,
                        basis: "measured CPU sqrt calibration n=100000".into(),
                    })
                })
                .await??
            };
            let m = &config.manifest.members[config.rank];
            let worker = WorkerGroup::join(
                config.manifest.clone(),
                &m.worker_id,
                &m.session,
                &config.token,
                security,
                &options,
            )
            .await?;
            let context = mesh_numerics::NumericalContext::new(
                worker.clone(),
                1000,
                capacity,
                allocator,
                options.clone(),
                config.tuning,
            )
            .await?;
            let metadata = json!({"rank":context.rank(),"size":context.size(),"capacities":context.capacities(),"backend":context.backend()});
            engine::created(
                Object::Group(Arc::new(Group {
                    worker,
                    context,
                    options,
                    communicator: 1001,
                })),
                metadata,
            )?
        }
        Request::GroupClose {} => {
            let g = group(&owner)?;
            g.worker.close(&g.options).await?;
            Reply::json(json!({"closed":true}))
        }
        Request::Send {
            destination,
            tag,
            layout,
        } => {
            let g = group(&owner)?;
            let tensor = tensors(&[layout], data)?.remove(0);
            g.worker
                .communicator(g.communicator)
                .send(destination, tag, &tensor, &g.options)
                .await?;
            Reply::json(json!({"sent":true}))
        }
        Request::Receive { source, tag } => {
            let g = group(&owner)?;
            tensor_reply(vec![
                g.worker
                    .communicator(g.communicator)
                    .receive(source, tag, &g.options)
                    .await?,
            ])
        }
        Request::Collective { operation, layouts } => {
            let g = group(&owner)?;
            tensor_reply(
                g.worker
                    .communicator(g.communicator)
                    .execute(operation, tensors(&layouts, data)?, &g.options)
                    .await?,
            )
        }
        Request::ArrayCreate {
            shape,
            precision,
            axis,
            tile,
            plan,
        } => {
            let g = group(&owner)?;
            let plan = if let Some(p) = plan {
                ensure!(p.shape == shape, "provided plan shape differs");
                p
            } else if let Some(tile) = tile {
                g.context.tiled_plan(shape, tile, precision)?
            } else {
                g.context.plan(shape, axis, precision)?
            };
            let count = plan.local_elements(g.context.rank());
            let tensor = Tensor::new(precision.dtype(), vec![count as u64], data, Endian::Little)?;
            let values = precision.decode(&tensor)?;
            let a = g.context.from_local(plan, precision, values).await?;
            new_array(g, a)?
        }
        Request::ArrayFull {
            shape,
            precision,
            value,
            axis,
        } => {
            let g = group(&owner)?;
            let plan = g.context.plan(shape, axis, precision)?;
            let a = g
                .context
                .from_function(plan, precision, move |_| value)
                .await?;
            new_array(g, a)?
        }
        Request::ArrayInfo {} => {
            let a = array(&owner)?;
            Reply::json(
                json!({"plan":a.array.plan(),"precision":a.array.precision(),"metrics":a.group.context.metrics()}),
            )
        }
        Request::ArrayLocal {} => {
            let a = array(&owner)?;
            tokio::task::spawn_blocking(move || local_snapshot(&a)).await??
        }
        Request::ArrayGather {} => {
            let a = array(&owner)?;
            let values = a.group.context.materialize(&a.array).await?;
            let t = a.array.precision().encode(&values)?;
            Reply {
                metadata: json!({"shape":a.array.plan().shape,"precision":a.array.precision()}),
                data: t.bytes().to_vec(),
                ..Reply::default()
            }
        }
        Request::ArrayRepartition { plan } => {
            let a = array(&owner)?;
            let out = a.group.context.repartition(&a.array, plan).await?;
            new_array(a.group.clone(), out)?
        }
        Request::ArrayCast { precision } => {
            let a = array(&owner)?;
            let out = a.group.context.cast(&a.array, precision).await?;
            new_array(a.group.clone(), out)?
        }
        Request::ArrayMap { operators } => {
            let a = array(&owner)?;
            let out = a.group.context.map(&a.array, &operators).await?;
            new_array(a.group.clone(), out)?
        }
        Request::ArrayBinary {
            other: rhs,
            operator,
        } => {
            let a = array(&owner)?;
            let b = other(rhs, &a.group)?;
            let out = a
                .group
                .context
                .elementwise(&a.array, &b.array, operator)
                .await?;
            new_array(a.group.clone(), out)?
        }
        Request::ArrayAxpby {
            other: rhs,
            alpha,
            beta,
        } => {
            let a = array(&owner)?;
            let b = other(rhs, &a.group)?;
            let out = a
                .group
                .context
                .axpby(alpha, &a.array, beta, &b.array)
                .await?;
            new_array(a.group.clone(), out)?
        }
        Request::ArrayReduce { reduction } => {
            let a = array(&owner)?;
            Reply::json(json!({"value":a.group.context.reduce(&a.array,reduction).await?}))
        }
        Request::ArrayNorm { norm } => {
            let a = array(&owner)?;
            Reply::json(json!({"value":a.group.context.norm(&a.array,norm).await?}))
        }
        Request::ArrayDot { other: rhs } => {
            let a = array(&owner)?;
            let b = other(rhs, &a.group)?;
            Reply::json(json!({"value":a.group.context.dot(&a.array,&b.array).await?}))
        }
        Request::ArrayMatvec { other: rhs } => {
            let a = array(&owner)?;
            let b = other(rhs, &a.group)?;
            let out = a.group.context.matvec(&a.array, &b.array).await?;
            new_array(a.group.clone(), out)?
        }
        Request::ArrayMatmul { other: rhs } => {
            let a = array(&owner)?;
            let b = other(rhs, &a.group)?;
            let out = a.group.context.matmul(&a.array, &b.array).await?;
            new_array(a.group.clone(), out)?
        }
        Request::ArrayTranspose {} => {
            let a = array(&owner)?;
            let out = a.group.context.transpose(&a.array).await?;
            new_array(a.group.clone(), out)?
        }
        Request::ArrayPermute { axes } => {
            let a = array(&owner)?;
            let out = a.group.context.permute_axes(&a.array, &axes).await?;
            new_array(a.group.clone(), out)?
        }
        Request::Cg { rhs, config } | Request::Jacobi { rhs, config } => {
            let a = array(&owner)?;
            let b = other(rhs, &a.group)?;
            let result = if cg {
                a.group
                    .context
                    .conjugate_gradient(&a.array, &b.array, None, &config)
                    .await?
            } else {
                a.group
                    .context
                    .jacobi(&a.array, &b.array, None, &config)
                    .await?
            };
            let mut reply = new_array(a.group.clone(), result.solution)?;
            reply.metadata["solver"] = json!({"status":result.status,"iterations":result.iterations,"residual_norms":result.residual_norms,"tolerance":result.tolerance});
            reply
        }
        Request::MonteCarlo { samples, seed } => {
            let g = group(&owner)?;
            let v = g.context.monte_carlo(samples, seed).await?;
            Reply::json(serde_json::to_value(v)?)
        }
        Request::Histogram { edges } => {
            let a = array(&owner)?;
            Reply::json(serde_json::to_value(
                a.group.context.histogram(&a.array, &edges).await?,
            )?)
        }
        Request::Nbody {
            masses,
            g,
            softening,
        } => {
            let a = array(&owner)?;
            let m = other(masses, &a.group)?;
            let out = a
                .group
                .context
                .nbody(&a.array, &m.array, g, softening)
                .await?;
            new_array(a.group.clone(), out)?
        }
    };
    Ok(result)
}

fn validate_json_data(value: &Value, depth: usize) -> AnyResult<()> {
    ensure!(depth <= 64, "JSON data nesting exceeds 64");
    match value {
        Value::Number(n) => {
            let spelling = n.to_string();
            if !spelling.contains(['.', 'e', 'E']) {
                ensure!(
                    spelling.parse::<i64>().is_ok(),
                    "JSON integer exceeds signed 64-bit range; use a typed tensor for u64"
                );
            } else {
                ensure!(
                    n.as_f64().is_some_and(f64::is_finite),
                    "JSON data number is not finite"
                );
            }
        }
        Value::Array(values) => {
            for v in values {
                validate_json_data(v, depth + 1)?;
            }
        }
        Value::Object(values) => {
            for v in values.values() {
                validate_json_data(v, depth + 1)?;
            }
        }
        _ => {}
    }
    Ok(())
}

fn local_snapshot(array: &Array) -> AnyResult<Reply> {
    let mut data = vec![];
    let mut partitions = vec![];
    for partition in array.array.local_partitions() {
        let tensor = match &partition.buffer {
            mesh_numerics::LocalBuffer::Host(tensor) => tensor.as_ref().clone(),
            mesh_numerics::LocalBuffer::Device { adapter, .. } => adapter
                .lock()
                .map_err(|_| anyhow::anyhow!("device lock poisoned"))?
                .download()?,
        };
        partitions.push(json!({"shard": partition.shard, "layout": tensor.layout()}));
        data.extend_from_slice(tensor.bytes());
    }
    Ok(Reply {
        metadata: json!({"partitions": partitions, "plan": array.array.plan(), "precision": array.array.precision()}),
        data,
        ..Reply::default()
    })
}
