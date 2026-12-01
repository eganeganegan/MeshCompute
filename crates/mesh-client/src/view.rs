use mesh_protocol::v1::*;
use serde_json::{Value, json};

pub fn artifact_json(descriptor: &ArtifactDescriptor) -> Value {
    let kind = ArtifactKind::try_from(descriptor.kind)
        .unwrap_or_default()
        .as_str_name()
        .trim_start_matches("ARTIFACT_KIND_")
        .to_ascii_lowercase()
        .replace('_', "-");
    json!({ "digest": descriptor.digest, "size": descriptor.size, "kind": kind })
}

pub fn job_json(job: Job) -> Value {
    let state = JobState::try_from(job.state).unwrap_or_default();
    let state = state
        .as_str_name()
        .trim_start_matches("JOB_STATE_")
        .to_ascii_lowercase();
    json!({
        "id": job.id, "state": state, "attempt": job.attempt,
        "worker_id": (!job.worker_id.is_empty()).then_some(job.worker_id),
        "submitted_at_ms": job.submitted_at_ms, "reason": job.reason,
        "execution_id": (!job.execution_id.is_empty()).then(|| hex::encode(&job.execution_id)),
        "retry_at_ms": (job.retry_at_ms != 0).then_some(job.retry_at_ms),
        "last_failure": failure_json(job.last_failure),
        "latest_checkpoint": job.latest_checkpoint.map(|checkpoint| json!({
            "attempt": checkpoint.attempt, "sequence": checkpoint.sequence,
            "published_at_ms": checkpoint.published_at_ms, "artifact": checkpoint.artifact.as_ref().map(artifact_json),
        })),
        "reservation": job.reservation.map(|r| json!({
            "cpus": r.cpus, "memory_bytes": r.memory_bytes, "host_memory_bytes": r.host_memory_bytes,
            "gpu_memory_bytes": r.gpu_memory_bytes, "gpu_devices": r.gpus.iter().map(gpu_json).collect::<Vec<_>>(),
            "exclusive": r.exclusive,
        })),
        "task": job.task.map(|task| json!({
            "argv": task.argv, "max_attempts": task.max_attempts,
            "retry": task.retry.map(|r| json!({
                "initial_backoff_ms": r.initial_backoff_ms, "max_backoff_ms": r.max_backoff_ms,
                "retry_worker_errors": r.retry_worker_errors, "retry_exit_codes": r.retry_exit_codes,
            })),
            "checkpoint": task.checkpoint.map(|p| json!({
                "path": p.path, "interval_ms": p.interval_ms, "resume_argv": p.resume_argv,
                "format": p.format, "portable": p.portable,
            })),
            "platform": task.platform.map(|platform| json!({
                "os": (!platform.os.is_empty()).then_some(platform.os),
                "arch": (!platform.arch.is_empty()).then_some(platform.arch),
            })),
            "resources": task.resources.map(|r| json!({
                "cpus": r.cpus.max(1), "memory_bytes": r.memory_bytes, "gpu_count": r.gpu_count,
                "gpu_memory_bytes": r.gpu_memory_bytes, "backend": r.backend,
                "requires": r.requires, "labels": r.labels, "exclusive": r.exclusive,
            })),
            "inputs": task.inputs.iter().map(|input| json!({
                "path": input.path, "executable": input.executable,
                "artifact": input.artifact.as_ref().map(artifact_json),
            })).collect::<Vec<_>>(),
            "outputs": task.outputs.iter().map(|output| json!({
                "path": output.path,
                "kind": ArtifactKind::try_from(output.kind).unwrap_or_default().as_str_name()
                    .trim_start_matches("ARTIFACT_KIND_").to_ascii_lowercase().replace('_', "-"),
            })).collect::<Vec<_>>(),
        })),
        "result": job.result.map(|result| json!({
            "exit_code": result.exit_code, "signal": result.signal,
            "duration_ms": result.duration_ms, "error": result.error,
        })),
        "outputs": job.outputs.iter().map(|output| json!({
            "path": output.path,
            "artifact": output.artifact.as_ref().map(artifact_json),
        })).collect::<Vec<_>>(),
        "execution_metadata": job.execution_metadata.as_ref().map(artifact_json),
        "result_manifest": job.result_manifest.as_ref().map(artifact_json),
    })
}

fn failure_json(value: i32) -> Option<String> {
    let failure = FailureClass::try_from(value).unwrap_or_default();
    (failure != FailureClass::Unspecified).then(|| {
        failure
            .as_str_name()
            .trim_start_matches("FAILURE_CLASS_")
            .to_ascii_lowercase()
    })
}

pub fn worker_json(worker: Worker) -> Value {
    json!({
        "id": worker.id, "name": worker.name, "online": worker.online,
        "last_seen_at_ms": worker.last_seen_at_ms, "active_attempts": worker.active_attempts,
        "health": WorkerHealth::try_from(worker.health).unwrap_or_default().as_str_name()
            .trim_start_matches("WORKER_HEALTH_").to_ascii_lowercase(),
        "mode": WorkerMode::try_from(worker.mode).unwrap_or_default().as_str_name()
            .trim_start_matches("WORKER_MODE_").to_ascii_lowercase(),
        "capabilities": worker.capabilities.map(|caps| json!({
            "os": caps.os, "arch": caps.arch, "cpu_parallelism": caps.cpu_parallelism,
            "system_memory_bytes": caps.system_memory_bytes,
            "hardware": serde_json::from_slice::<Value>(&caps.inventory_json).ok(),
            "calibration": serde_json::from_slice::<Value>(&caps.calibration_json).ok(),
            "telemetry": serde_json::from_slice::<Value>(&caps.telemetry_json).ok(),
            "cache": caps.cache.map(|cache| json!({
                "capacity_bytes": cache.capacity_bytes, "used_bytes": cache.used_bytes,
                "pinned_bytes": cache.pinned_bytes,
                "artifacts": cache.artifacts.iter().map(artifact_json).collect::<Vec<_>>(),
                "bytes_read": cache.bytes_read, "bytes_written": cache.bytes_written,
                "cache_hits": cache.cache_hits, "cache_misses": cache.cache_misses,
                "evictions": cache.evictions, "integrity_failures": cache.integrity_failures,
                "active_transfers": cache.active_transfers,
                "active_transfer_bytes": cache.active_transfer_bytes,
                "bandwidth_bytes_per_second": cache.bandwidth_bytes_per_second,
                "latency_ms": cache.latency_ms,
                "network_bytes_sent": cache.network_bytes_sent,
                "network_bytes_received": cache.network_bytes_received,
            })),
            "capacity": caps.capacity.map(|c| json!({
                "cpu_slots": c.cpu_slots, "memory_bytes": c.memory_bytes,
                "max_concurrency": c.max_concurrency, "gpu_devices": c.gpus.iter().map(gpu_json).collect::<Vec<_>>(),
                "executables": c.executables, "labels": c.labels, "exclusive": c.exclusive,
                "cgroup_enforcement": c.cgroup_enforcement,
            })),
        })),
    })
}

pub fn gpu_json(gpu: &GpuDevice) -> Value {
    json!({
        "id": gpu.id, "backend": gpu.backend, "selector": gpu.selector,
        "memory_bytes": gpu.memory_bytes, "shares_host_memory": gpu.shares_host_memory,
    })
}
