"""Measure shared-artifact staging against an isolated MeshCompute cluster."""

import argparse
import json
import os
from pathlib import Path
import random
import statistics
import subprocess
import tempfile
import time


def mesh(*args):
    output = subprocess.run(
        [options.mesh, *args], check=True, stdout=subprocess.PIPE, text=True, timeout=180
    )
    return json.loads(output.stdout)


def wait_until(probe, seconds):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        result = probe()
        if result is not None:
            return result
        time.sleep(0.05)
    raise TimeoutError("cluster did not reach the expected state")


def ready_worker():
    online = [worker for worker in mesh("nodes") if worker["online"]]
    if len(online) == 1:
        return online[0]
    if online:
        raise RuntimeError("benchmark requires exactly one online worker")
    return None


def terminal_job(job_id):
    job = mesh("inspect", str(job_id))
    if job["state"] == "succeeded":
        return job
    if job["state"] not in ("queued", "running"):
        raise RuntimeError(f"benchmark task failed: {job}")
    return None


def benchmark(directory, worker):
    source = directory / "input.bin"
    rng = random.Random(1)
    with source.open("wb") as stream:
        for _ in range(options.mib):
            stream.write(
                b"\x6d" * (1 << 20)
                if options.fixture == "repeated"
                else rng.randbytes(1 << 20)
            )
    artifact = mesh("artifact", "put", str(source))
    cache = worker["capabilities"]["cache"]
    if any(item["digest"] == artifact["digest"] for item in cache["artifacts"]):
        raise RuntimeError("begin with an empty cache")
    prefix = f'{artifact["digest"]}=data/shared.bin'
    samples = []
    for index in range(options.runs):
        before = mesh("artifact", "inventory")["metrics"]
        started = time.monotonic()
        submitted = mesh(
            "submit", "--any-platform", "--input", prefix, "--output", "checksum.txt",
            "--", "/bin/sh", "-c", "cksum < data/shared.bin > checksum.txt",
        )
        job = wait_until(lambda: terminal_job(submitted["id"]), 180)
        elapsed_ms = round((time.monotonic() - started) * 1000)
        after = mesh("artifact", "inventory")["metrics"]
        metadata_path = directory / f"metadata-{index}.json"
        mesh("artifact", "get", job["execution_metadata"]["digest"], "--output", str(metadata_path))
        metadata = json.loads(metadata_path.read_text())
        samples.append(
            {
                "staging_ms": metadata["staging_ms"],
                "completion_ms": elapsed_ms,
                "cache_hits": metadata["cache_hits"],
                "cache_misses": metadata["cache_misses"],
                "download_payload_bytes": after["network_bytes_sent"] - before["network_bytes_sent"],
                "upload_payload_bytes": after["network_bytes_received"] - before["network_bytes_received"],
                "checksum_artifact": job["outputs"][0]["artifact"]["digest"],
            }
        )
    if len({sample["checksum_artifact"] for sample in samples}) != 1:
        raise RuntimeError("checksum result changed between runs")
    hits = sum(sample["cache_hits"] for sample in samples)
    misses = sum(sample["cache_misses"] for sample in samples)
    return {
        "controller": os.environ.get("MESH_CONTROLLER"),
        "worker_os": worker["capabilities"]["os"],
        "worker_arch": worker["capabilities"]["arch"],
        "worker_cache_bytes": cache["capacity_bytes"],
        "worker_bandwidth_bytes_per_second": cache["bandwidth_bytes_per_second"],
        "worker_latency_ms": cache["latency_ms"],
        "worker_compression": options.worker_compression,
        "fixture": options.fixture,
        "dataset": artifact,
        "input_cache_hit_rate": hits / (hits + misses),
        "warm_median_staging_ms": statistics.median(sample["staging_ms"] for sample in samples[1:]),
        "warm_median_completion_ms": statistics.median(sample["completion_ms"] for sample in samples[1:]),
        "samples": samples,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mesh", default="mesh", help="path to the release MeshCompute CLI")
    parser.add_argument("--fixture", choices=("repeated", "random"), default="repeated")
    parser.add_argument("--worker-compression", choices=("none", "rle"), default="none")
    parser.add_argument("--mib", type=int, default=64)
    parser.add_argument("--runs", type=int, default=5)
    options = parser.parse_args()
    if options.mib < 1 or options.runs < 2:
        parser.error("use at least 1 MiB and 2 runs")
    with tempfile.TemporaryDirectory(prefix="mesh-artifact-bench-") as temp:
        print(json.dumps(benchmark(Path(temp), wait_until(ready_worker, 20)), indent=2))
