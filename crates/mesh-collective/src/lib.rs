//! Failure-aware, fixed-membership collectives over a separate TCP/TLS data plane.
//! See docs/design/collectives.md for matching, numerical and failure contracts.
mod algorithms;
mod buffer;
mod control;
mod group;
#[cfg(all(feature = "metal", target_os = "macos"))]
pub mod metal;
mod transport;

pub use algorithms::{Algorithm, Operation};
use anyhow::{Result, ensure};
pub use buffer::{
    DType, DeviceStaging, Endian, Layout, Reduction, Tensor, require_staging_backend,
};
use control::{Control, Hello, Request};
pub use group::{Group, Member, WIRE_VERSION};
use std::{
    collections::VecDeque,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};
use tokio::{
    io::AsyncReadExt,
    net::TcpListener,
    sync::{Mutex, Notify, OwnedSemaphorePermit, Semaphore},
};
pub use transport::{Cancellation, Options, Security};
use transport::{Failure, Writer, bounded, read_json, write_json};
const MAX_FRAME: usize = buffer::MAX_TENSOR_BYTES + 2048;
const MAILBOX_BYTES: usize = 128 * 1024 * 1024;
const MAX_PENDING: usize = 256;

/// Bulk-plane framing counters, excluding TLS and dedicated control socket bytes.
#[derive(Clone, Copy, Debug, Default, serde::Serialize, serde::Deserialize)]
pub struct Traffic {
    pub sent_frame_bytes: u64,
    pub received_frame_bytes: u64,
    pub sent_frames: u64,
    pub received_frames: u64,
}
#[derive(Default)]
struct TrafficCounters {
    sent_bytes: AtomicU64,
    received_bytes: AtomicU64,
    sent_frames: AtomicU64,
    received_frames: AtomicU64,
}
impl TrafficCounters {
    fn snapshot(&self) -> Traffic {
        Traffic {
            sent_frame_bytes: self.sent_bytes.load(Ordering::Relaxed),
            received_frame_bytes: self.received_bytes.load(Ordering::Relaxed),
            sent_frames: self.sent_frames.load(Ordering::Relaxed),
            received_frames: self.received_frames.load(Ordering::Relaxed),
        }
    }
}

struct Message {
    source: usize,
    class: u8,
    context: u64,
    sequence: u64,
    tag: u64,
    bytes: Vec<u8>,
    _permit: OwnedSemaphorePermit,
}
struct Mailbox {
    pending: Mutex<VecDeque<Message>>,
    changed: Notify,
}
struct Inner {
    group: Group,
    rank: usize,
    peers: Vec<Option<Mutex<Writer>>>,
    control: Control,
    coordinator: Option<Mutex<tokio::task::JoinHandle<()>>>,
    inbox: Arc<Mailbox>,
    failure: Failure,
    gate: Mutex<()>,
    sequence: AtomicU64,
    closing: Arc<AtomicBool>,
    traffic: Arc<TrafficCounters>,
}
impl Drop for Inner {
    fn drop(&mut self) {
        self.failure.abort("last local group handle dropped");
    }
}
#[derive(Clone)]
pub struct WorkerGroup(Arc<Inner>);
#[derive(Clone)]
pub struct Communicator {
    group: WorkerGroup,
    context: u64,
}
/// Listeners reserved by an embedding launcher before distributing a manifest.
/// Keep these sockets bound through admission to avoid a probe/rebind port race.
pub struct BoundListeners {
    pub data: TcpListener,
    /// Required only for rank zero, which hosts the control service.
    pub control: Option<TcpListener>,
}

impl WorkerGroup {
    /// Join an immutable admitted manifest. Rank zero hosts the separate control
    /// service. Every member must join before the deadline. TLS is mandatory off loopback.
    pub async fn join(
        group: Group,
        worker_id: &str,
        session: &str,
        token: &str,
        security: Option<Security>,
        options: &Options,
    ) -> Result<Self> {
        Self::join_inner(group, worker_id, session, token, security, options, None).await
    }

    /// Join using owned sockets whose local addresses must exactly match the
    /// manifest. Authentication and admission checks are identical to `join`.
    pub async fn join_with_listeners(
        group: Group,
        worker_id: &str,
        session: &str,
        token: &str,
        security: Option<Security>,
        options: &Options,
        listeners: BoundListeners,
    ) -> Result<Self> {
        Self::join_inner(
            group,
            worker_id,
            session,
            token,
            security,
            options,
            Some(listeners),
        )
        .await
    }

    async fn join_inner(
        group: Group,
        worker_id: &str,
        session: &str,
        token: &str,
        security: Option<Security>,
        options: &Options,
        listeners: Option<BoundListeners>,
    ) -> Result<Self> {
        group.validate()?;
        transport::check_token(token)?;
        let rank = group.rank(worker_id, session)?;
        ensure!(
            security.is_some()
                || (group.control_address.ip().is_loopback()
                    && group
                        .members
                        .iter()
                        .all(|m| m.data_address.ip().is_loopback())),
            "non-loopback collective endpoints require mutual TLS"
        );
        let failure = Failure::new();
        let joined=bounded(&failure,options,async {
            let listeners = match listeners {
                Some(listeners) => listeners,
                None => BoundListeners {
                    data: TcpListener::bind(group.members[rank].data_address).await?,
                    control: if rank == 0 { Some(TcpListener::bind(group.control_address).await?) } else { None },
                },
            };
            ensure!(listeners.data.local_addr()? == group.members[rank].data_address, "data listener does not match admitted endpoint");
            ensure!(listeners.control.is_some() == (rank == 0), "only rank zero requires a control listener");
            if let Some(control) = &listeners.control { ensure!(control.local_addr()? == group.control_address, "control listener does not match admitted endpoint"); }
            let listener = listeners.data;
            let coordinator = if rank==0 {
                let control_listener=listeners.control.expect("validated rank-zero listener");
                Some(Mutex::new(tokio::spawn(control::coordinator(control_listener,group.clone(),token.into(),security.clone(),options.timeout,failure.clone()))))
            } else { None };
            let control=Control::connect(&group,rank,token,&security,&failure).await?;
            let digest=group.digest()?;
            let accepting=async {
                let mut sockets=vec![]; let mut ranks=std::collections::BTreeSet::new();
                for _ in 0..rank {
                    let mut stream=transport::accept(&listener,&security).await?;
                    let hello: Hello=read_json(&mut stream).await?;
                    ensure!(hello.digest==digest && transport::token_equal(&hello.token,token) && hello.rank<rank && ranks.insert(hello.rank),"peer admission rejected");
                    write_json(&mut stream,&Hello{digest:digest.clone(),token:token.into(),rank}).await?;
                    sockets.push((hello.rank,stream));
                }
                Ok::<_,anyhow::Error>(sockets)
            };
            let connecting=async {
                let mut sockets=vec![];
                for (peer, member) in group.members.iter().enumerate().skip(rank+1) {
                    let mut stream=transport::connect(member.data_address,&security).await?;
                    write_json(&mut stream,&Hello{digest:digest.clone(),token:token.into(),rank}).await?;
                    let hello: Hello=read_json(&mut stream).await?;
                    ensure!(hello.digest==digest && transport::token_equal(&hello.token,token) && hello.rank==peer,"peer identity mismatch");
                    sockets.push((peer,stream));
                }
                Ok::<_,anyhow::Error>(sockets)
            };
            let (incoming,outgoing)=tokio::try_join!(accepting,connecting)?;
            let inbox=Arc::new(Mailbox{pending:Mutex::new(VecDeque::new()),changed:Notify::new()});
            let budget=Arc::new(Semaphore::new(MAILBOX_BYTES));
            let closing=Arc::new(AtomicBool::new(false));
            let traffic=Arc::new(TrafficCounters::default());
            let mut peers: Vec<Option<Mutex<Writer>>>=(0..group.members.len()).map(|_|None).collect();
            for (peer,stream) in incoming.into_iter().chain(outgoing) {
                let (mut reader,writer)=tokio::io::split(stream); peers[peer]=Some(Mutex::new(writer));
                let inbox=inbox.clone(); let budget=budget.clone(); let fail=failure.clone(); let closing=closing.clone(); let traffic=traffic.clone();
                tokio::spawn(async move {
                    let reading=async {
                        loop {
                            let n=reader.read_u32().await? as usize;
                            ensure!((25..=MAX_FRAME).contains(&n),"invalid data frame length");
                            let permit=budget.clone().acquire_many_owned(n as u32).await?;
                            let mut bytes=vec![0;n]; reader.read_exact(&mut bytes).await?;
                            traffic.received_bytes.fetch_add((n+4) as u64,Ordering::Relaxed); traffic.received_frames.fetch_add(1,Ordering::Relaxed);
                            let class=bytes[0]; ensure!(class<=1,"invalid message class");
                            let context=u64::from_be_bytes(bytes[1..9].try_into()?);
                            let sequence=u64::from_be_bytes(bytes[9..17].try_into()?);
                            let tag=u64::from_be_bytes(bytes[17..25].try_into()?);
                            let mut pending=inbox.pending.lock().await;
                            ensure!(pending.len()<MAX_PENDING,"unmatched message count exceeded");
                            pending.push_back(Message{source:peer,class,context,sequence,tag,bytes,_permit:permit});
                            drop(pending); inbox.changed.notify_waiters();
                        }
                        #[allow(unreachable_code)] Ok::<(),anyhow::Error>(())
                    };
                    tokio::select! { result=reading=>if let Err(error)=result && !closing.load(Ordering::SeqCst) {fail.abort(format!("rank {peer} data disconnect/protocol error: {error}"));}, _=fail.failed()=>{} }
                });
            }
            let joined = Self(Arc::new(Inner{group,rank,peers,control,coordinator,inbox,failure:failure.clone(),gate:Mutex::new(()),sequence:AtomicU64::new(0),closing,traffic}));
            // Keep confirmation inside the same total admission deadline.
            joined.communicator(0).execute(Operation::Barrier, vec![], options).await?;
            Ok(joined)
        }).await?;
        Ok(joined)
    }
    pub fn traffic(&self) -> Traffic {
        self.0.traffic.snapshot()
    }
    pub fn rank(&self) -> usize {
        self.0.rank
    }
    pub fn manifest(&self) -> &Group {
        &self.0.group
    }
    pub fn size(&self) -> usize {
        self.0.group.members.len()
    }
    /// Context IDs isolate user tags and collective traffic. Every rank must use
    /// the same ID; v1 communicators contain the entire admitted group.
    pub fn communicator(&self, context: u64) -> Communicator {
        Communicator {
            group: self.clone(),
            context,
        }
    }
    /// Collective graceful shutdown. All ranks must call this after their last operation.
    pub async fn close(&self, options: &Options) -> Result<()> {
        bounded(&self.0.failure, options, async {
            let _gate = self.0.gate.lock().await;
            ensure!(
                !self.0.closing.swap(true, Ordering::SeqCst),
                "group already closed"
            );
            let sequence = self.0.sequence.fetch_add(1, Ordering::SeqCst);
            self.0.control.exchange(Request::Close { sequence }).await?;
            // Rank zero owns the coordinator. Keep its runtime alive until every
            // close reply has been sent, even if the caller exits immediately.
            if let Some(coordinator) = &self.0.coordinator {
                (&mut *coordinator.lock().await).await?;
            }
            Ok(())
        })
        .await
    }
    /// Observe a permanent group failure from higher-level distributed operations.
    pub async fn aborted(&self) -> String {
        self.0.failure.failed().await
    }
    pub fn abort(&self, reason: impl Into<String>) {
        self.0.failure.abort(reason);
    }
}
impl Communicator {
    pub fn rank(&self) -> usize {
        self.group.rank()
    }
    pub fn size(&self) -> usize {
        self.group.size()
    }
    pub async fn send(
        &self,
        destination: usize,
        tag: u64,
        tensor: &Tensor,
        options: &Options,
    ) -> Result<()> {
        bounded(
            &self.group.0.failure,
            options,
            self.transmit(destination, 0, 0, tag, tensor),
        )
        .await
    }
    pub async fn receive(&self, source: usize, tag: u64, options: &Options) -> Result<Tensor> {
        bounded(
            &self.group.0.failure,
            options,
            self.accept(source, 0, 0, tag),
        )
        .await
    }
    async fn transmit(
        &self,
        destination: usize,
        class: u8,
        sequence: u64,
        tag: u64,
        tensor: &Tensor,
    ) -> Result<()> {
        ensure!(
            destination < self.size() && destination != self.rank(),
            "peer rank must be a different group member"
        );
        ensure!(
            !self.group.0.closing.load(Ordering::SeqCst),
            "group is closed"
        );
        let encoded = tensor.encode()?;
        let mut writer = self.group.0.peers[destination]
            .as_ref()
            .unwrap()
            .lock()
            .await;
        let mut header = [0u8; 25];
        header[0] = class;
        header[1..9].copy_from_slice(&self.context.to_be_bytes());
        header[9..17].copy_from_slice(&sequence.to_be_bytes());
        header[17..25].copy_from_slice(&tag.to_be_bytes());
        transport::write_parts_frame(&mut *writer, &header, &encoded).await?;
        self.group
            .0
            .traffic
            .sent_bytes
            .fetch_add((encoded.len() + 29) as u64, Ordering::Relaxed);
        self.group
            .0
            .traffic
            .sent_frames
            .fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
    async fn accept(&self, source: usize, class: u8, sequence: u64, tag: u64) -> Result<Tensor> {
        ensure!(
            source < self.size() && source != self.rank(),
            "peer rank must be a different group member"
        );
        ensure!(
            !self.group.0.closing.load(Ordering::SeqCst),
            "group is closed"
        );
        loop {
            let changed = self.group.0.inbox.changed.notified();
            // Register before inspecting the queue to avoid a lost notification.
            tokio::pin!(changed);
            changed.as_mut().enable();
            let mut pending = self.group.0.inbox.pending.lock().await;
            if let Some(index) = pending.iter().position(|m| {
                m.source == source
                    && m.class == class
                    && m.context == self.context
                    && m.sequence == sequence
                    && m.tag == tag
            }) {
                let message = pending.remove(index).unwrap();
                return Tensor::decode(&message.bytes[25..]);
            }
            drop(pending);
            changed.await;
        }
    }
    pub async fn execute(
        &self,
        operation: Operation,
        inputs: Vec<Tensor>,
        options: &Options,
    ) -> Result<Vec<Tensor>> {
        bounded(&self.group.0.failure, options, async {
            let _gate = self.group.0.gate.lock().await;
            ensure!(
                !self.group.0.closing.load(Ordering::SeqCst),
                "group is closed"
            );
            let sequence = self.group.0.sequence.fetch_add(1, Ordering::SeqCst);
            let layout = operation.validate(self.rank(), self.size(), &inputs)?;
            let descriptor = serde_json::to_string(&(self.context, &operation, &layout))?;
            self.group
                .0
                .control
                .exchange(Request::Begin {
                    sequence,
                    descriptor,
                })
                .await?;
            let expected_layout = layout;
            let output = self.run(sequence, &operation, inputs).await?;
            for tensor in &output {
                ensure!(
                    Some(tensor.layout()) == expected_layout.as_ref(),
                    "collective result layout mismatch"
                );
            }
            self.group
                .0
                .control
                .exchange(Request::Finish { sequence })
                .await?;
            Ok(output)
        })
        .await
    }
    /// Synchronous backend staging belongs on a blocking executor. The caller
    /// retains the device object; no GPU address is transmitted.
    pub async fn all_reduce_device<D: DeviceStaging + Send + 'static>(
        &self,
        mut device: D,
        op: Reduction,
        algorithm: Algorithm,
        options: &Options,
    ) -> Result<D> {
        bounded(&self.group.0.failure, options, async {
            let (device_back, tensor) = tokio::task::spawn_blocking(move || {
                let tensor = device.download()?;
                Ok::<_, anyhow::Error>((device, tensor))
            })
            .await??;
            device = device_back;
            let mut result = self
                .execute(
                    Operation::AllReduce {
                        reduction: op,
                        algorithm,
                    },
                    vec![tensor],
                    options,
                )
                .await?;
            let tensor = result.remove(0);
            tokio::task::spawn_blocking(move || {
                device.upload(&tensor)?;
                Ok(device)
            })
            .await?
        })
        .await
    }
}
