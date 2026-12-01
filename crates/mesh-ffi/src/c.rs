//! ABI v1. All incoming pointers remain caller-owned; outgoing buffers have IDs.
use crate::engine::{self, Error, Result};
use std::{
    collections::HashMap,
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{
        Mutex, OnceLock,
        atomic::{AtomicU64, Ordering},
    },
};
#[repr(C)]
pub struct MeshBuffer {
    pub data: *const u8,
    pub len: usize,
    pub id: u64,
}
impl Default for MeshBuffer {
    fn default() -> Self {
        Self {
            data: std::ptr::null(),
            len: 0,
            id: 0,
        }
    }
}
#[repr(C)]
#[derive(Default)]
pub struct MeshReply {
    pub metadata: MeshBuffer,
    pub data: MeshBuffer,
    pub handle: u64,
    pub job_id: u64,
    pub job_state: i32,
}
static BUFFERS: OnceLock<Mutex<HashMap<u64, Box<[u8]>>>> = OnceLock::new();
static NEXT_BUFFER: AtomicU64 = AtomicU64::new(1);
fn allocate(bytes: Vec<u8>) -> Result<MeshBuffer> {
    if bytes.is_empty() {
        return Ok(MeshBuffer::default());
    }
    let bytes = bytes.into_boxed_slice();
    let id = NEXT_BUFFER
        .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |v| v.checked_add(1))
        .map_err(|_| Error::new(10, "buffer IDs exhausted"))?;
    if id == u64::MAX {
        return Err(Error::new(10, "buffer IDs exhausted"));
    }
    let buffer = MeshBuffer {
        data: bytes.as_ptr(),
        len: bytes.len(),
        id,
    };
    BUFFERS
        .get_or_init(Mutex::default)
        .lock()
        .map_err(|_| Error::new(10, "buffer registry poisoned"))?
        .insert(id, bytes);
    Ok(buffer)
}
fn free(buffer: &mut MeshBuffer) -> Result<()> {
    if buffer.id == 0 {
        if buffer.data.is_null() && buffer.len == 0 {
            return Ok(());
        }
        return Err(Error::new(2, "invalid zero-id buffer"));
    }
    let mut buffers = BUFFERS
        .get_or_init(Mutex::default)
        .lock()
        .map_err(|_| Error::new(10, "buffer registry poisoned"))?;
    let old = buffers
        .get(&buffer.id)
        .ok_or_else(|| Error::new(3, "buffer already freed or unknown"))?;
    if old.as_ptr() != buffer.data || old.len() != buffer.len {
        return Err(Error::new(2, "buffer pointer/length was modified"));
    }
    buffers.remove(&buffer.id);
    *buffer = MeshBuffer::default();
    Ok(())
}
unsafe fn call(error: *mut MeshBuffer, f: impl FnOnce() -> Result<()>) -> i32 {
    if !error.is_null() {
        // SAFETY: caller promises a valid writable output slot.
        unsafe { error.write(MeshBuffer::default()) };
    }
    let result = catch_unwind(AssertUnwindSafe(f))
        .unwrap_or_else(|_| Err(Error::new(10, "native ABI call panicked")));
    match result {
        Ok(()) => 0,
        Err(e) => {
            if !error.is_null() {
                if let Ok(b) = allocate(serde_json::to_vec(&e).unwrap_or_default()) {
                    // SAFETY: same caller-owned output slot.
                    unsafe { error.write(b) };
                }
            }
            e.code
        }
    }
}
unsafe fn bytes<'a>(pointer: *const u8, len: usize, limit: usize) -> Result<&'a [u8]> {
    if len > limit {
        return Err(Error::new(2, "input byte count exceeds limit"));
    }
    if len == 0 {
        return Ok(&[]);
    }
    if pointer.is_null() {
        return Err(Error::new(2, "null input with a nonzero length"));
    } // SAFETY: the ABI caller guarantees a readable nonaliased span for this call.
    Ok(unsafe { std::slice::from_raw_parts(pointer, len) })
}
/// ABI major in high 16 bits; minor in low 16 bits. Does not initialize a runtime.
#[unsafe(no_mangle)]
pub extern "C" fn mesh_abi_version_v1() -> u32 {
    engine::ABI_VERSION
}
/// # Safety
/// Input spans must be readable for their lengths. Outputs must be valid writable,
/// aligned slots, disjoint from inputs, not concurrently accessed, and initially empty.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn mesh_request_start_v1(
    owner: u64,
    metadata: *const u8,
    metadata_len: usize,
    data: *const u8,
    data_len: usize,
    out: *mut u64,
    error: *mut MeshBuffer,
) -> i32 {
    // SAFETY: exported contract applies to all raw pointers used below.
    unsafe {
        call(error, || {
            if out.is_null() {
                return Err(Error::new(2, "request output is null"));
            }
            out.write(0);
            let m = bytes(metadata, metadata_len, engine::MAX_METADATA)?;
            let d = bytes(data, data_len, engine::MAX_DATA)?.to_vec();
            let id = engine::start(owner, m, d)?;
            out.write(id);
            Ok(())
        })
    }
}
/// # Safety
/// Output and error are writable, aligned, disjoint slots, initially empty.
/// Returned buffers must be released exactly once using mesh_buffer_free_v1.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn mesh_request_poll_v1(
    request: u64,
    wait_ms: u32,
    out: *mut MeshReply,
    error: *mut MeshBuffer,
) -> i32 {
    let mut pending = false;
    // SAFETY: pointer validity and nonaliasing are guaranteed by the caller.
    let code = unsafe {
        call(error, || {
            if out.is_null() {
                return Err(Error::new(2, "reply output is null"));
            }
            out.write(MeshReply::default());
            let Some(reply) = engine::poll(request, wait_ms)? else {
                pending = true;
                return Ok(());
            };
            let handle = reply.metadata["handle"].as_u64().unwrap_or(0);
            let job = reply.metadata.get("job").unwrap_or(&reply.metadata);
            let job_id = job["id"].as_u64().unwrap_or(0);
            let job_state = match job["state"].as_str() {
                Some("queued") => 1,
                Some("running") => 2,
                Some("cancelling") => 3,
                Some("succeeded") => 4,
                Some("failed") => 5,
                Some("cancelled") => 6,
                Some("lost") => 7,
                _ => 0,
            };
            let mut metadata = allocate(
                serde_json::to_vec(&reply.metadata).map_err(|e| Error::new(10, e.to_string()))?,
            )?;
            let data = match allocate(reply.data) {
                Ok(v) => v,
                Err(e) => {
                    let _ = free(&mut metadata);
                    return Err(e);
                }
            };
            out.write(MeshReply {
                metadata,
                data,
                handle,
                job_id,
                job_state,
            });
            Ok(())
        })
    };
    if code == 0 && pending { 1 } else { code }
}
/// # Safety
/// Error is null or a valid writable empty output slot.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn mesh_request_cancel_v1(request: u64, error: *mut MeshBuffer) -> i32 {
    // SAFETY: caller owns the error slot.
    unsafe { call(error, || engine::cancel(request)) }
}
/// # Safety
/// Error is null or a valid writable empty output slot. Concurrent callers must
/// synchronize ownership; operations already holding a handle retain their references.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn mesh_handle_release_v1(handle: u64, error: *mut MeshBuffer) -> i32 {
    // SAFETY: caller owns the error slot.
    unsafe { call(error, || engine::release(handle)) }
}
/// # Safety
/// Out is a writable aligned handle slot; error is null or an empty writable buffer slot.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn mesh_handle_retain_v1(
    handle: u64,
    out: *mut u64,
    error: *mut MeshBuffer,
) -> i32 {
    // SAFETY: caller owns valid, disjoint output slots.
    unsafe {
        call(error, || {
            if out.is_null() {
                return Err(Error::new(2, "handle output is null"));
            }
            out.write(0);
            out.write(engine::retain(handle)?);
            Ok(())
        })
    }
}
/// # Safety
/// Buffer points to an owned, unmodified returned buffer slot. Never pass foreign
/// allocations or alias this slot concurrently. The slot is cleared on success.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn mesh_buffer_free_v1(buffer: *mut MeshBuffer) -> i32 {
    catch_unwind(AssertUnwindSafe(|| {
        if buffer.is_null() {
            return 2;
        } // SAFETY: caller guarantees the buffer slot is readable and writable.
        match free(unsafe { &mut *buffer }) {
            Ok(()) => 0,
            Err(e) => e.code,
        }
    }))
    .unwrap_or(10)
}
