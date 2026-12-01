use futures_util::FutureExt;
use mesh_client::Client;
use mesh_collective::WorkerGroup;
use mesh_numerics::{DistributedArray, NumericalContext};
use serde::Serialize;
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    sync::{
        Arc, Condvar, Mutex, OnceLock,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

pub const ABI_VERSION: u32 = 0x0001_0000;
pub const MAX_METADATA: usize = 16 * 1024 * 1024;
pub const MAX_DATA: usize = 64 * 1024 * 1024;
#[derive(Clone, Debug, Serialize)]
pub struct Error {
    pub code: i32,
    pub message: String,
}
impl Error {
    pub fn new(code: i32, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}
impl std::error::Error for Error {}
impl From<anyhow::Error> for Error {
    fn from(e: anyhow::Error) -> Self {
        let message = format!("{e:#}");
        let code = if message.contains("deadline") || message.contains("timed out") {
            6
        } else if message.contains("Unauthenticated") || message.contains("PermissionDenied") {
            5
        } else if message.contains("unsupported") || message.contains("not implemented") {
            9
        } else if message.contains("group aborted") || message.contains("group failed") {
            11
        } else if message.contains("transport")
            || message.contains("Unavailable")
            || message.contains("connection")
        {
            4
        } else {
            2
        };
        Self { code, message }
    }
}
pub type Result<T> = std::result::Result<T, Error>;
#[derive(Clone, Debug, Default)]
pub struct Reply {
    pub metadata: Value,
    pub data: Vec<u8>,
    pub(crate) created: Vec<u64>,
}
impl Reply {
    pub fn json(v: Value) -> Self {
        Self {
            metadata: v,
            ..Self::default()
        }
    }
}
pub(crate) struct Group {
    pub worker: WorkerGroup,
    pub context: NumericalContext,
    pub options: mesh_collective::Options,
    pub communicator: u64,
}
pub(crate) struct Array {
    pub group: Arc<Group>,
    pub array: DistributedArray,
}
pub(crate) enum Object {
    Client(Client),
    Group(Arc<Group>),
    Array(Arc<Array>),
    Request(Arc<Pending>),
}
struct State {
    runtime: tokio::runtime::Runtime,
    pid: u32,
    next: AtomicU64,
    nonce: u64,
    objects: Mutex<HashMap<u64, Arc<Object>>>,
}
static STATE: OnceLock<std::result::Result<State, String>> = OnceLock::new();
fn state() -> Result<&'static State> {
    let value = STATE.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .map(|runtime| State {
                runtime,
                pid: std::process::id(),
                nonce: ((u32::from_ne_bytes(mesh_client::random::<4>().unwrap_or([1, 0, 0, 0]))
                    & 0x7fff_ffff) as u64)
                    << 32,
                next: AtomicU64::new(1),
                objects: Mutex::new(HashMap::new()),
            })
            .map_err(|e| e.to_string())
    });
    let s = value.as_ref().map_err(|e| Error::new(10, e))?;
    if s.pid != std::process::id() {
        return Err(Error::new(
            9,
            "MeshCompute handles cannot be used after fork; use a fresh spawn process",
        ));
    }
    Ok(s)
}
/// Allocate without wrapping, using atomics available throughout our Rust MSRV range.
pub(crate) fn next_counter(counter: &AtomicU64, limit: u64) -> Result<u64> {
    let mut current = counter.load(Ordering::Relaxed);
    loop {
        let next = current
            .checked_add(1)
            .filter(|next| *next <= limit)
            .ok_or_else(|| Error::new(10, "resource IDs exhausted"))?;
        match counter.compare_exchange_weak(current, next, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => return Ok(current),
            Err(actual) => current = actual,
        }
    }
}
pub(crate) fn insert(object: Object) -> Result<u64> {
    let s = state()?;
    let id = next_counter(&s.next, u32::MAX as u64)?;
    s.objects
        .lock()
        .map_err(|_| Error::new(10, "registry poisoned"))?
        .insert(s.nonce | id, Arc::new(object));
    Ok(s.nonce | id)
}
pub(crate) fn object(id: u64) -> Result<Arc<Object>> {
    state()?
        .objects
        .lock()
        .map_err(|_| Error::new(10, "registry poisoned"))?
        .get(&id)
        .cloned()
        .ok_or_else(|| Error::new(3, "invalid or released handle"))
}
/// Acquire a separately releasable reference without exposing Rust pointers.
pub fn retain(id: u64) -> Result<u64> {
    let value = object(id)?;
    let s = state()?;
    let new_id = next_counter(&s.next, u32::MAX as u64)?;
    s.objects
        .lock()
        .map_err(|_| Error::new(10, "registry poisoned"))?
        .insert(s.nonce | new_id, value);
    Ok(s.nonce | new_id)
}
pub fn release(id: u64) -> Result<()> {
    let removed = state()?
        .objects
        .lock()
        .map_err(|_| Error::new(10, "registry poisoned"))?
        .remove(&id)
        .ok_or_else(|| Error::new(3, "invalid or released handle"))?;
    drop(removed);
    Ok(())
}
pub(crate) fn group_for(owner: &Arc<Object>) -> Option<Arc<Group>> {
    match owner.as_ref() {
        Object::Group(g) => Some(g.clone()),
        Object::Array(a) => Some(a.group.clone()),
        _ => None,
    }
}
struct AbortGroup {
    group: Option<Arc<Group>>,
    done: bool,
}
impl AbortGroup {
    fn finish(&mut self, success: bool) {
        self.done = success;
    }
}
impl Drop for AbortGroup {
    fn drop(&mut self) {
        if !self.done {
            if let Some(g) = &self.group {
                g.worker.abort("language operation failed or was cancelled");
            }
        }
    }
}
pub(crate) struct Pending {
    result: Mutex<Option<Result<Reply>>>,
    ready: Condvar,
    abort: Mutex<Option<tokio::task::AbortHandle>>,
    delivered: AtomicBool,
    pub cancelled: Arc<AtomicBool>,
    cooperative: bool,
}
impl Drop for Pending {
    fn drop(&mut self) {
        if let Ok(a) = self.abort.lock() {
            if let Some(a) = a.as_ref() {
                a.abort();
            }
        }
        if !self.delivered.load(Ordering::Acquire) {
            if let Ok(r) = self.result.lock() {
                if let Some(Ok(reply)) = r.as_ref() {
                    for id in &reply.created {
                        let _ = release(*id);
                    }
                }
            }
        }
    }
}
/// Start immediately without blocking on the network. Payload is copied by language boundaries.
pub fn start(owner: u64, metadata: &[u8], data: Vec<u8>) -> Result<u64> {
    if metadata.len() > MAX_METADATA || data.len() > MAX_DATA {
        return Err(Error::new(2, "request exceeds metadata/data limit"));
    }
    let owner = if owner == 0 {
        None
    } else {
        Some(object(owner)?)
    };
    let mut guard = AbortGroup {
        group: owner.as_ref().and_then(group_for),
        done: false,
    };
    let mut value: Value =
        serde_json::from_slice(metadata).map_err(|e| Error::new(2, e.to_string()))?;
    if value["api_version"] != 1 {
        return Err(Error::new(9, "expected request api_version=1"));
    }
    let deadline = value
        .as_object_mut()
        .and_then(|v| v.remove("deadline_ms"))
        .map(|v| {
            v.as_u64()
                .ok_or_else(|| Error::new(2, "deadline_ms must be an integer"))
        })
        .transpose()?
        .unwrap_or(600000);
    if !(1..=86400000).contains(&deadline) {
        return Err(Error::new(2, "request deadline must be 1..86400000 ms"));
    }
    value
        .as_object_mut()
        .ok_or_else(|| Error::new(2, "request must be an object"))?
        .remove("api_version");
    let pending = Arc::new(Pending {
        result: Mutex::new(None),
        ready: Condvar::new(),
        abort: Mutex::new(None),
        delivered: AtomicBool::new(false),
        cooperative: value["op"] == "workflow",
        cancelled: Arc::new(AtomicBool::new(false)),
    });
    let weak = Arc::downgrade(&pending);
    let cancellation = pending.cancelled.clone();
    let task = state()?.runtime.spawn(async move {
        let result = std::panic::AssertUnwindSafe(tokio::time::timeout(
            Duration::from_millis(deadline),
            crate::api::execute(owner, value, data, cancellation),
        ))
        .catch_unwind()
        .await
        .map_err(|_| Error::new(10, "native operation panicked"))
        .and_then(|v| v.map_err(|_| Error::new(6, "operation deadline exceeded")))
        .and_then(|v| v);
        guard.finish(result.is_ok());
        if let Some(p) = weak.upgrade() {
            let mut r = p.result.lock().expect("result lock poisoned");
            if r.is_none() {
                *r = Some(result);
                p.ready.notify_all();
            } else if let Ok(reply) = result {
                for id in reply.created {
                    let _ = release(id);
                }
            }
        } else if let Ok(reply) = result {
            for id in reply.created {
                let _ = release(id);
            }
        }
    });
    *pending
        .abort
        .lock()
        .map_err(|_| Error::new(10, "request lock poisoned"))? = Some(task.abort_handle());
    insert(Object::Request(pending))
}
/// None means pending; polling does not cancel or consume a completed result.
pub fn poll(id: u64, wait_ms: u32) -> Result<Option<Reply>> {
    if wait_ms > 60000 {
        return Err(Error::new(2, "poll wait exceeds 60 seconds"));
    }
    let o = object(id)?;
    let Object::Request(p) = o.as_ref() else {
        return Err(Error::new(3, "handle is not a request"));
    };
    let mut r = p
        .result
        .lock()
        .map_err(|_| Error::new(10, "result lock poisoned"))?;
    if r.is_none() && wait_ms > 0 {
        r = p
            .ready
            .wait_timeout_while(r, Duration::from_millis(wait_ms.into()), |v| v.is_none())
            .map_err(|_| Error::new(10, "result lock poisoned"))?
            .0;
    }
    match r.as_ref() {
        None => Ok(None),
        Some(Err(e)) => Err(e.clone()),
        Some(Ok(reply)) => {
            p.delivered.store(true, Ordering::Release);
            let mut reply = reply.clone();
            reply.metadata["api_version"] = json!(1);
            Ok(Some(reply))
        }
    }
}
pub fn cancel(id: u64) -> Result<()> {
    let o = object(id)?;
    let Object::Request(p) = o.as_ref() else {
        return Err(Error::new(3, "handle is not a request"));
    };
    p.cancelled.store(true, Ordering::Release);
    if p.cooperative {
        return Ok(());
    }
    let mut r = p
        .result
        .lock()
        .map_err(|_| Error::new(10, "result lock poisoned"))?;
    if r.is_none() {
        *r = Some(Err(Error::new(
            7,
            "request cancelled; accepted remote tasks require explicit job cancellation",
        )));
        if let Some(a) = p
            .abort
            .lock()
            .map_err(|_| Error::new(10, "request lock poisoned"))?
            .as_ref()
        {
            a.abort();
        }
        p.ready.notify_all();
    }
    Ok(())
}
pub(crate) fn created(object: Object, mut metadata: Value) -> Result<Reply> {
    let handle = insert(object)?;
    metadata["handle"] = json!(handle);
    Ok(Reply {
        metadata,
        created: vec![handle],
        ..Reply::default()
    })
}
