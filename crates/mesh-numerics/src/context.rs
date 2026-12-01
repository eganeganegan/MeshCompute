use crate::{
    Capacity, DistributedArray, Owner, PartitionPlan, Precision,
    buffer::{BufferAllocator, LocalBuffer, LocalPartition},
};
use anyhow::{Result, ensure};
use mesh_collective::{
    Algorithm, Communicator, DType, Endian, Operation, Options, Reduction, Tensor, Traffic,
    WorkerGroup,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    future::Future,
    sync::{
        Arc, Mutex as StdMutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Instant,
};
use tokio::sync::{Mutex, MutexGuard};

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Tuning {
    pub chunk_elements: usize,
    pub panel_width: usize,
    pub overlap: bool,
    pub reduction: Algorithm,
}
impl Default for Tuning {
    fn default() -> Self {
        Self {
            chunk_elements: 8192,
            panel_width: 32,
            overlap: false,
            reduction: Algorithm::Linear,
        }
    }
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Metrics {
    pub elapsed_ns: u64,
    pub communication_ns: u64,
    pub compute_ns: u64,
    pub staging_ns: u64,
    pub buffer_ns: u64,
    pub sent_frame_bytes: u64,
    pub received_frame_bytes: u64,
    pub sent_frames: u64,
    pub received_frames: u64,
}
#[derive(Default)]
struct Counters {
    comm: AtomicU64,
    compute: AtomicU64,
    staging: AtomicU64,
    buffers: AtomicU64,
}
pub struct NumericalContext {
    pub(crate) group: WorkerGroup,
    pub(crate) comm: Communicator,
    pub(crate) allocator: Arc<dyn BufferAllocator>,
    pub(crate) options: Options,
    pub(crate) tuning: Tuning,
    pub(crate) capacities: Vec<Capacity>,
    gate: Mutex<u64>,
    latest: StdMutex<Metrics>,
}
struct PendingAdmission {
    group: WorkerGroup,
    armed: bool,
}
impl Drop for PendingAdmission {
    fn drop(&mut self) {
        if self.armed {
            self.group
                .abort("numerical admission failed or its future was dropped");
        }
    }
}
pub(crate) struct Op<'a> {
    pub ctx: &'a NumericalContext,
    _gate: MutexGuard<'a, u64>,
    seq: u64,
    packet: AtomicU64,
    stop: Arc<AtomicBool>,
    counts: Arc<Counters>,
    deadline: tokio::time::Instant,
    start: Instant,
    initial: Traffic,
    done: bool,
}
impl Drop for Op<'_> {
    fn drop(&mut self) {
        if !self.done {
            self.stop.store(true, Ordering::Relaxed);
            self.ctx
                .group
                .abort("numerical operation failed or its future was dropped");
        }
    }
}
impl NumericalContext {
    pub async fn new(
        group: WorkerGroup,
        context: u64,
        capacity: Capacity,
        allocator: Arc<dyn BufferAllocator>,
        options: Options,
        tuning: Tuning,
    ) -> Result<Self> {
        let mut ctx = Self {
            comm: group.communicator(context),
            group,
            allocator,
            options,
            tuning,
            capacities: vec![],
            gate: Mutex::new(0),
            latest: StdMutex::new(Metrics::default()),
        };
        let op = ctx.begin(&"initialize-numerical-context-v1").await?;
        ensure!(
            (1..=65536).contains(&ctx.tuning.chunk_elements)
                && (1..=4096).contains(&ctx.tuning.panel_width),
            "invalid numerical transfer/panel bounds"
        );
        capacity.validate()?;
        let allocator = ctx.allocator.clone();
        op.compute(move |_| allocator.probe()).await?;
        let encoded = serde_json::to_vec(&capacity)?;
        ensure!(encoded.len() <= 1020, "capacity record too large");
        let mut bytes = vec![0u8; 1024];
        bytes[..4].copy_from_slice(&(encoded.len() as u32).to_le_bytes());
        bytes[4..4 + encoded.len()].copy_from_slice(&encoded);
        let tensor = Tensor::new(DType::U8, vec![1024], bytes, Endian::Little)?;
        let tensors = op
            .collective(
                Operation::AllGather {
                    algorithm: Algorithm::Ring,
                },
                vec![tensor],
            )
            .await?;
        let mut capacities = vec![];
        for t in tensors {
            let n = u32::from_le_bytes(t.bytes()[..4].try_into()?) as usize;
            ensure!(n <= 1020, "invalid capacity record");
            let c: Capacity = serde_json::from_slice(&t.bytes()[4..4 + n])?;
            c.validate()?;
            capacities.push(c);
        }
        ensure!(
            capacities.iter().any(|c| c.weight > 0.0),
            "group has no positive compute capacity"
        );
        op.finish(()).await?;
        ctx.capacities = capacities;
        Ok(ctx)
    }
    pub fn rank(&self) -> usize {
        self.group.rank()
    }
    pub fn size(&self) -> usize {
        self.group.size()
    }
    pub fn capacities(&self) -> &[Capacity] {
        &self.capacities
    }
    pub fn metrics(&self) -> Metrics {
        self.latest.lock().expect("metrics lock poisoned").clone()
    }
    pub fn backend(&self) -> &str {
        self.allocator.name()
    }
    pub fn plan(
        &self,
        shape: Vec<usize>,
        axis: usize,
        precision: Precision,
    ) -> Result<PartitionPlan> {
        let base = PartitionPlan {
            version: 1,
            group_digest: self.group.manifest().digest()?,
            owners: self
                .group
                .manifest()
                .members
                .iter()
                .map(|m| Owner {
                    worker_id: m.worker_id.clone(),
                    session: m.session.clone(),
                })
                .collect(),
            shape: vec![],
            layout: crate::Layout::Block { axis },
            capacities: self.capacities.clone(),
            shards: vec![],
        };
        base.block(shape, axis, precision, self.capacities.clone())
    }
    pub(crate) fn validate_plan(&self, plan: &PartitionPlan, precision: Precision) -> Result<()> {
        plan.validate(precision)?;
        ensure!(
            plan.group_digest == self.group.manifest().digest()?
                && plan.owners
                    == self
                        .group
                        .manifest()
                        .members
                        .iter()
                        .map(|m| Owner {
                            worker_id: m.worker_id.clone(),
                            session: m.session.clone()
                        })
                        .collect::<Vec<_>>(),
            "array belongs to a different group/epoch"
        );
        for (rank, capacity) in self.capacities.iter().enumerate() {
            let count = plan.local_elements(rank);
            ensure!(
                count as u64 * precision.width() as u64 <= capacity.memory_bytes
                    && (count == 0 || capacity.weight > 0.0),
                "partition exceeds current worker admission"
            );
        }
        Ok(())
    }
    pub(crate) fn validate(&self, array: &DistributedArray) -> Result<()> {
        self.validate_plan(&array.plan, array.precision)?;
        let ids: Vec<_> = array.local.iter().map(|p| p.shard).collect();
        let expected: Vec<_> = array
            .plan
            .shards
            .iter()
            .enumerate()
            .filter(|(_, s)| s.owner == self.rank())
            .map(|(i, _)| i)
            .collect();
        ensure!(
            ids == expected,
            "local ownership metadata differs from partition plan"
        );
        for p in &array.local {
            ensure!(
                p.buffer.layout().dtype == array.precision.dtype()
                    && p.buffer.layout().byte_len()?
                        == array.plan.shards[p.shard].elements()? * array.precision.width(),
                "local buffer has incompatible layout"
            );
        }
        Ok(())
    }
    pub(crate) async fn begin(&self, description: &impl Serialize) -> Result<Op<'_>> {
        let mut admission = PendingAdmission {
            group: self.group.clone(),
            armed: true,
        };
        let start = Instant::now();
        let deadline = tokio::time::Instant::now()
            .checked_add(self.options.timeout)
            .ok_or_else(|| anyhow::anyhow!("numerical deadline overflow"))?;
        // Admission is bounded before an Op can hold the serialization lock.
        let gate = tokio::select! {
            _=self.options.cancellation.cancelled()=>{self.group.abort("numerical operation cancelled");return Err(anyhow::anyhow!("numerical operation cancelled"));},
            reason=self.group.aborted()=>return Err(anyhow::anyhow!("group aborted: {reason}")),
            result=tokio::time::timeout_at(deadline,self.gate.lock())=>match result {Ok(gate)=>gate,Err(_)=>{self.group.abort("numerical admission deadline");return Err(anyhow::anyhow!("numerical operation deadline exceeded"));}},
        };
        let mut gate = gate;
        let seq = *gate;
        *gate += 1;
        let op = Op {
            ctx: self,
            _gate: gate,
            seq,
            packet: AtomicU64::new(0),
            stop: Arc::new(AtomicBool::new(false)),
            counts: Arc::new(Counters::default()),
            deadline,
            start,
            initial: self.group.traffic(),
            done: false,
        };
        admission.armed = false;
        ensure!(
            seq < u32::MAX as u64 / 2,
            "numerical operation sequence exhausted"
        );
        let descriptor = serde_json::to_vec(&(seq, &self.tuning, description))?;
        let digest = Sha256::digest(descriptor);
        let tensors = op
            .collective(
                Operation::AllGather {
                    algorithm: Algorithm::Ring,
                },
                vec![Tensor::new(
                    DType::U8,
                    vec![32],
                    digest.to_vec(),
                    Endian::Little,
                )?],
            )
            .await?;
        ensure!(
            tensors.iter().all(|t| t.bytes() == digest.as_slice()),
            "numerical operation/partition descriptors differ"
        );
        Ok(op)
    }
    pub async fn barrier(&self) -> Result<()> {
        let op = self.begin(&"numerical-barrier").await?;
        op.finish(()).await
    }
    pub async fn update_capacities(&mut self, capacities: Vec<Capacity>) -> Result<()> {
        let op = self.begin(&("update-capacities", &capacities)).await?;
        ensure!(
            capacities.len() == self.size() && capacities.iter().any(|c| c.weight > 0.0),
            "invalid updated capacities"
        );
        for c in &capacities {
            c.validate()?;
        }
        op.finish(()).await?;
        self.capacities = capacities;
        Ok(())
    }
    pub async fn close(&self) -> Result<()> {
        self.group.close(&self.options).await
    }
    pub async fn gather_records<T: Serialize>(&self, value: &T) -> Result<Vec<serde_json::Value>> {
        let op = self.begin(&"gather-numerical-diagnostics").await?;
        let bytes = serde_json::to_vec(value)?;
        ensure!(bytes.len() <= 8192 - 4, "diagnostic record exceeds 8 KiB");
        let mut payload = vec![0; 8192];
        payload[..4].copy_from_slice(&(bytes.len() as u32).to_le_bytes());
        payload[4..4 + bytes.len()].copy_from_slice(&bytes);
        let result = op
            .collective(
                Operation::AllGather {
                    algorithm: Algorithm::Ring,
                },
                vec![Tensor::new(DType::U8, vec![8192], payload, Endian::Little)?],
            )
            .await?;
        let records = result
            .iter()
            .map(|t| {
                let n = u32::from_le_bytes(t.bytes()[..4].try_into()?) as usize;
                ensure!(n <= 8188, "invalid diagnostics");
                Ok(serde_json::from_slice(&t.bytes()[4..4 + n])?)
            })
            .collect::<Result<Vec<_>>>()?;
        op.finish(records).await
    }
}
impl Op<'_> {
    async fn wait<T>(&self, future: impl Future<Output = Result<T>>) -> Result<T> {
        let result = tokio::select! {biased;
            reason=self.ctx.group.aborted()=>Err(anyhow::anyhow!("group aborted: {reason}")),
            _=self.ctx.options.cancellation.cancelled()=>Err(anyhow::anyhow!("numerical operation cancelled")),
            result=tokio::time::timeout_at(self.deadline,future)=>match result {Ok(value)=>value,Err(_)=>Err(anyhow::anyhow!("numerical operation deadline exceeded"))},
        };
        if let Err(error) = &result {
            self.stop.store(true, Ordering::Relaxed);
            self.ctx.group.abort(error.to_string());
        }
        result
    }
    pub async fn compute<T: Send + 'static>(
        &self,
        work: impl FnOnce(&AtomicBool) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let stop = self.stop.clone();
        let counts = self.counts.clone();
        self.wait(async move {
            tokio::task::spawn_blocking(move || {
                let start = Instant::now();
                let value = work(&stop);
                counts
                    .compute
                    .fetch_add(start.elapsed().as_nanos() as u64, Ordering::Relaxed);
                value
            })
            .await?
        })
        .await
    }
    pub async fn collective(
        &self,
        operation: Operation,
        inputs: Vec<Tensor>,
    ) -> Result<Vec<Tensor>> {
        let start = Instant::now();
        let options = Options {
            timeout: self
                .deadline
                .saturating_duration_since(tokio::time::Instant::now()),
            cancellation: self.ctx.options.cancellation.clone(),
        };
        let result = self
            .wait(self.ctx.comm.execute(operation, inputs, &options))
            .await;
        self.counts
            .comm
            .fetch_add(start.elapsed().as_nanos() as u64, Ordering::Relaxed);
        result
    }
    pub async fn finish<T>(mut self, value: T) -> Result<T> {
        self.collective(Operation::Barrier, vec![]).await?;
        let now = self.ctx.group.traffic();
        *self.ctx.latest.lock().expect("metrics lock poisoned") = Metrics {
            elapsed_ns: self.start.elapsed().as_nanos() as u64,
            communication_ns: self.counts.comm.load(Ordering::Relaxed),
            compute_ns: self.counts.compute.load(Ordering::Relaxed),
            staging_ns: self.counts.staging.load(Ordering::Relaxed),
            buffer_ns: self.counts.buffers.load(Ordering::Relaxed),
            sent_frame_bytes: now.sent_frame_bytes - self.initial.sent_frame_bytes,
            received_frame_bytes: now.received_frame_bytes - self.initial.received_frame_bytes,
            sent_frames: now.sent_frames - self.initial.sent_frames,
            received_frames: now.received_frames - self.initial.received_frames,
        };
        self.done = true;
        Ok(value)
    }
    pub async fn read(&self, buffer: &LocalBuffer, precision: Precision) -> Result<Vec<f64>> {
        if let Some(t) = buffer.host_clone() {
            return precision.decode(&t);
        }
        let device = buffer.device_clone().unwrap();
        let expected = buffer.layout().clone();
        let start = Instant::now();
        let result = self
            .wait(async {
                tokio::task::spawn_blocking(move || {
                    let tensor = device
                        .lock()
                        .map_err(|_| anyhow::anyhow!("device lock poisoned"))?
                        .download()?;
                    ensure!(tensor.layout() == &expected, "staged tensor layout changed");
                    precision.decode(&tensor)
                })
                .await?
            })
            .await;
        self.counts
            .staging
            .fetch_add(start.elapsed().as_nanos() as u64, Ordering::Relaxed);
        result
    }
    pub async fn buffer(&self, values: Vec<f64>, precision: Precision) -> Result<LocalBuffer> {
        let allocator = self.ctx.allocator.clone();
        let start = Instant::now();
        let result = self
            .wait(async {
                tokio::task::spawn_blocking(move || allocator.allocate(precision.encode(&values)?))
                    .await?
            })
            .await;
        let elapsed = start.elapsed().as_nanos() as u64;
        self.counts.buffers.fetch_add(elapsed, Ordering::Relaxed);
        if self.ctx.allocator.name() != "host" {
            self.counts.staging.fetch_add(elapsed, Ordering::Relaxed);
        }
        result
    }
    pub async fn array(
        &self,
        plan: PartitionPlan,
        precision: Precision,
        values: Vec<(usize, Vec<f64>)>,
    ) -> Result<DistributedArray> {
        self.ctx.validate_plan(&plan, precision)?;
        let mut local = vec![];
        for (shard, data) in values {
            ensure!(
                data.len() == plan.shards[shard].elements()?,
                "local data length mismatch"
            );
            local.push(LocalPartition {
                shard,
                buffer: self.buffer(data, precision).await?,
            });
        }
        let a = DistributedArray {
            plan,
            precision,
            local,
        };
        self.ctx.validate(&a)?;
        Ok(a)
    }
    pub async fn local_values(&self, a: &DistributedArray) -> Result<Vec<(usize, Vec<f64>)>> {
        self.ctx.validate(a)?;
        let mut data = vec![];
        for p in &a.local {
            data.push((p.shard, self.read(&p.buffer, a.precision).await?));
        }
        Ok(data)
    }
    pub async fn reduce(
        &self,
        values: &[f64],
        precision: Precision,
        reduction: Reduction,
    ) -> Result<Vec<f64>> {
        let precision = precision.accumulator();
        let chunk = self
            .ctx
            .tuning
            .chunk_elements
            .min((64 * 1024 * 1024) / (self.ctx.size() * precision.width()));
        let mut out = vec![];
        for values in values.chunks(chunk) {
            let mut result = self
                .collective(
                    Operation::AllReduce {
                        reduction,
                        algorithm: self.ctx.tuning.reduction,
                    },
                    vec![precision.encode(values)?],
                )
                .await?;
            out.extend(precision.decode(&result.remove(0))?);
        }
        Ok(out)
    }
    pub async fn counts(&self, values: &[u64]) -> Result<Vec<u64>> {
        let mut out = vec![];
        let chunk = self
            .ctx
            .tuning
            .chunk_elements
            .min(64 * 1024 * 1024 / (self.ctx.size() * 8));
        for part in values.chunks(chunk) {
            let t = Tensor::new(
                DType::U64,
                vec![part.len() as u64],
                part.iter().flat_map(|n| n.to_le_bytes()).collect(),
                Endian::Little,
            )?;
            let result = self
                .collective(
                    Operation::AllReduce {
                        reduction: Reduction::Sum,
                        algorithm: self.ctx.tuning.reduction,
                    },
                    vec![t],
                )
                .await?;
            out.extend(
                result[0]
                    .bytes()
                    .as_chunks::<8>()
                    .0
                    .iter()
                    .map(|v| u64::from_le_bytes(*v)),
            );
        }
        Ok(out)
    }
    /// Every rank advances the same packet schedule; only the endpoints transfer.
    /// An application acknowledgement bounds unmatched message count to one.
    pub async fn transfer(
        &self,
        source: usize,
        destination: usize,
        len: usize,
        values: Option<&[f64]>,
        precision: Precision,
    ) -> Result<Option<Vec<f64>>> {
        if source == destination {
            return Ok(if self.ctx.rank() == source {
                Some(
                    values
                        .ok_or_else(|| anyhow::anyhow!("missing local transfer data"))?
                        .to_vec(),
                )
            } else {
                None
            });
        }
        let mut received = if self.ctx.rank() == destination {
            Some(Vec::with_capacity(len))
        } else {
            None
        };
        for offset in (0..len).step_by(self.ctx.tuning.chunk_elements) {
            let count = (len - offset).min(self.ctx.tuning.chunk_elements);
            let packet = self.packet.fetch_add(1, Ordering::Relaxed);
            ensure!(
                packet < u32::MAX as u64,
                "numerical packet sequence exhausted"
            );
            let tag = (self.seq << 32) | packet;
            let ack = tag | (1u64 << 63);
            let options = Options {
                timeout: self
                    .deadline
                    .saturating_duration_since(tokio::time::Instant::now()),
                cancellation: self.ctx.options.cancellation.clone(),
            };
            let start = Instant::now();
            if self.ctx.rank() == source {
                let data = values.ok_or_else(|| anyhow::anyhow!("missing transfer source"))?;
                ensure!(data.len() == len, "transfer length mismatch");
                self.wait(self.ctx.comm.send(
                    destination,
                    tag,
                    &precision.encode(&data[offset..offset + count])?,
                    &options,
                ))
                .await?;
                let confirmation = self
                    .wait(self.ctx.comm.receive(destination, ack, &options))
                    .await?;
                ensure!(
                    confirmation.bytes() == [1],
                    "invalid numerical transfer acknowledgement"
                );
            } else if self.ctx.rank() == destination {
                let tensor = self
                    .wait(self.ctx.comm.receive(source, tag, &options))
                    .await?;
                let data = precision.decode(&tensor)?;
                ensure!(data.len() == count, "numerical chunk length mismatch");
                received.as_mut().unwrap().extend(data);
                self.wait(self.ctx.comm.send(
                    source,
                    ack,
                    &Tensor::new(DType::U8, vec![1], vec![1], Endian::Little)?,
                    &options,
                ))
                .await?;
            }
            self.counts
                .comm
                .fetch_add(start.elapsed().as_nanos() as u64, Ordering::Relaxed);
        }
        Ok(received)
    }
    pub async fn broadcast(
        &self,
        source: usize,
        members: &[usize],
        len: usize,
        values: Option<&[f64]>,
        precision: Precision,
    ) -> Result<Option<Vec<f64>>> {
        ensure!(members.contains(&source), "panel root is not a participant");
        let mut result = if self.ctx.rank() == source {
            Some(
                values
                    .ok_or_else(|| anyhow::anyhow!("missing panel data"))?
                    .to_vec(),
            )
        } else {
            None
        };
        for &rank in members {
            if rank != source {
                let data = self.transfer(source, rank, len, values, precision).await?;
                if self.ctx.rank() == rank {
                    result = data;
                }
            }
        }
        Ok(result)
    }
}
pub(crate) fn check_stop(stop: &AtomicBool) -> Result<()> {
    ensure!(!stop.load(Ordering::Relaxed), "numerical kernel cancelled");
    Ok(())
}
