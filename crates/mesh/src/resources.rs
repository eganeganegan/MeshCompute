use std::collections::HashSet;

use mesh_protocol::v1::{Capabilities, GpuDevice, Reservation, ResourceCapacity, ResourceRequest};

pub const MAX_SLOTS: u32 = 64;
const GPU_BACKENDS: &[&str] = &["cuda", "hip", "metal"];

pub(crate) fn canonical_arch(arch: &str) -> &str {
    match arch {
        "arm64" => "aarch64",
        "amd64" => "x86_64",
        _ => arch,
    }
}

pub(crate) fn label(value: &str) -> bool {
    (1..=64).contains(&value.len())
        && value.bytes().all(|byte| {
            byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b':' | b'=')
        })
}

fn labels(values: &[String]) -> bool {
    values.len() <= MAX_SLOTS as usize
        && values.iter().all(|value| label(value))
        && values.iter().collect::<HashSet<_>>().len() == values.len()
}

pub(crate) fn valid_request(request: &ResourceRequest) -> bool {
    request.cpus <= 4096
        && request.gpu_count <= MAX_SLOTS
        && (request.gpu_count != 0 || request.gpu_memory_bytes == 0)
        && match request.backend.as_str() {
            "" | "native" => true,
            backend => request.gpu_count > 0 && GPU_BACKENDS.contains(&backend),
        }
        && labels(&request.requires)
        && labels(&request.labels)
        && labels(&request.exclusive)
}

pub(crate) fn valid_capacity(caps: &Capabilities) -> bool {
    caps.capacity.as_ref().is_none_or(|capacity| {
        capacity.cpu_slots > 0
            && capacity.cpu_slots <= caps.cpu_parallelism
            && (1..=MAX_SLOTS.min(capacity.cpu_slots)).contains(&capacity.max_concurrency)
            && caps
                .system_memory_bytes
                .is_none_or(|total| capacity.memory_bytes.unwrap_or(0) <= total)
            && labels(&capacity.executables)
            && labels(&capacity.labels)
            && labels(&capacity.exclusive)
            && capacity.gpus.len() <= MAX_SLOTS as usize
            && capacity.gpus.iter().all(|gpu| {
                label(&gpu.id)
                    && GPU_BACKENDS.contains(&gpu.backend.as_str())
                    && !gpu.selector.is_empty()
                    && gpu.selector.len() <= 64
                    && gpu
                        .selector
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
            })
            && capacity
                .gpus
                .iter()
                .map(|gpu| &gpu.id)
                .collect::<HashSet<_>>()
                .len()
                == capacity.gpus.len()
            && capacity
                .gpus
                .iter()
                .map(|gpu| (&gpu.backend, &gpu.selector))
                .collect::<HashSet<_>>()
                .len()
                == capacity.gpus.len()
    })
}

pub(crate) fn capacity(caps: Capabilities) -> ResourceCapacity {
    caps.capacity.unwrap_or(ResourceCapacity {
        cpu_slots: caps.cpu_parallelism,
        memory_bytes: None,
        max_concurrency: 1,
        ..ResourceCapacity::default()
    })
}

pub(crate) fn legacy_reservation() -> Reservation {
    Reservation {
        cpus: 1,
        ..Reservation::default()
    }
}

/// Uses a snapshot of the worker's active reservations within an assignment transaction.
pub(crate) fn reserve(
    capacity: &ResourceCapacity,
    active: &[Reservation],
    request: Option<&ResourceRequest>,
) -> Option<Reservation> {
    let defaults = ResourceRequest::default();
    let request = request.unwrap_or(&defaults);
    let cpus = request.cpus.max(1);
    if active.len() >= capacity.max_concurrency as usize
        || !request
            .requires
            .iter()
            .all(|value| capacity.executables.contains(value))
        || !request
            .labels
            .iter()
            .all(|value| capacity.labels.contains(value))
        || !request
            .exclusive
            .iter()
            .all(|value| capacity.exclusive.contains(value))
    {
        return None;
    }
    let active_cpus = active
        .iter()
        .try_fold(0u32, |used, entry| used.checked_add(entry.cpus))?;
    if active_cpus.checked_add(cpus)? > capacity.cpu_slots {
        return None;
    }
    let active_memory = active.iter().try_fold(0u64, |used, entry| {
        used.checked_add(entry.host_memory_bytes)
    })?;
    let remaining_memory = capacity
        .memory_bytes
        .unwrap_or(0)
        .saturating_sub(active_memory);
    if request.memory_bytes > remaining_memory {
        return None;
    }
    let exclusives: HashSet<_> = active.iter().flat_map(|entry| &entry.exclusive).collect();
    if request
        .exclusive
        .iter()
        .any(|value| exclusives.contains(value))
    {
        return None;
    }

    let mut host_memory = request.memory_bytes;
    let mut gpus = Vec::new();
    if request.gpu_count > 0 {
        let busy: HashSet<_> = active
            .iter()
            .flat_map(|entry| &entry.gpus)
            .map(|gpu| &gpu.id)
            .collect();
        let available = capacity.gpus.iter().filter(|gpu| {
            !busy.contains(&gpu.id) && gpu.memory_bytes.unwrap_or(0) >= request.gpu_memory_bytes
        });
        for backend in GPU_BACKENDS.iter().copied().filter(|backend| {
            matches!(request.backend.as_str(), "" | "native") || request.backend == *backend
        }) {
            // Prefer dedicated devices to minimize competition for host memory.
            let mut candidates: Vec<&GpuDevice> = available
                .clone()
                .filter(|gpu| gpu.backend == backend)
                .collect();
            candidates.sort_by_key(|gpu| (gpu.shares_host_memory, gpu.id.as_str()));
            if candidates.len() < request.gpu_count as usize {
                continue;
            }
            candidates.truncate(request.gpu_count as usize);
            let shared = candidates
                .iter()
                .filter(|gpu| gpu.shares_host_memory)
                .count() as u64;
            let Some(total) = request
                .gpu_memory_bytes
                .checked_mul(shared)
                .and_then(|bytes| bytes.checked_add(request.memory_bytes))
            else {
                continue;
            };
            if total > remaining_memory {
                continue;
            }
            gpus = candidates.into_iter().cloned().collect();
            host_memory = total;
            break;
        }
        if gpus.is_empty() {
            return None;
        }
    }
    Some(Reservation {
        cpus,
        memory_bytes: request.memory_bytes,
        host_memory_bytes: host_memory,
        gpu_memory_bytes: request.gpu_memory_bytes,
        gpus,
        exclusive: request.exclusive.clone(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accounts_slots_labels_exclusivity_and_gpu_memory() {
        let metal = |id: &str| GpuDevice {
            id: id.into(),
            selector: "1".into(),
            backend: "metal".into(),
            memory_bytes: Some(4),
            shares_host_memory: true,
        };
        let capacity = ResourceCapacity {
            cpu_slots: 6,
            max_concurrency: 3,
            memory_bytes: Some(16),
            gpus: vec![metal("gpu:0"), metal("gpu:1")],
            executables: vec!["gromacs".into()],
            labels: vec!["office".into()],
            exclusive: vec!["instrument".into()],
            cgroup_enforcement: false,
        };
        let request = ResourceRequest {
            cpus: 3,
            memory_bytes: 5,
            gpu_count: 1,
            gpu_memory_bytes: 4,
            backend: "metal".into(),
            requires: vec!["gromacs".into()],
            labels: vec!["office".into()],
            exclusive: vec!["instrument".into()],
        };
        let first = reserve(&capacity, &[], Some(&request)).unwrap();
        assert_eq!(first.host_memory_bytes, 9);
        assert_eq!(first.gpus[0].id, "gpu:0");
        assert!(reserve(&capacity, std::slice::from_ref(&first), Some(&request)).is_none());
        let mut second = request;
        second.exclusive.clear();
        assert!(reserve(&capacity, std::slice::from_ref(&first), Some(&second)).is_none());
        second.memory_bytes = 3;
        let second_reservation =
            reserve(&capacity, std::slice::from_ref(&first), Some(&second)).unwrap();
        assert_eq!(second_reservation.gpus[0].id, "gpu:1");
        assert!(reserve(&capacity, &[first, second_reservation], None).is_none());
        second.requires = vec!["not-installed".into()];
        assert!(reserve(&capacity, &[], Some(&second)).is_none());
    }

    #[test]
    fn unknown_memory_is_not_allocatable() {
        let capacity = ResourceCapacity {
            cpu_slots: 2,
            max_concurrency: 1,
            ..Default::default()
        };
        let request = ResourceRequest {
            memory_bytes: 1,
            ..Default::default()
        };
        assert!(reserve(&capacity, &[], Some(&request)).is_none());
        assert!(reserve(&capacity, &[], None).is_some());
    }
}
