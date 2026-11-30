#!/usr/bin/env python3
"""Controlled local command benchmark with unprivileged telemetry and raw evidence.

Run identical commands across randomized policy trials. This harness measures a
local workload; distributed policy comparisons require separate live-cluster trials.
"""
import argparse
import bisect
import hashlib
import json
import math
import platform
import subprocess
import threading
import time
from pathlib import Path


def percentile(values, fraction):
    if not values:
        return None
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, math.ceil(fraction * len(ordered)) - 1)]


def integrate_power(samples, sensor, start_ms, end_ms, max_gap_ms):
    """Trapezoidal integral, with interpolation only between bracketing samples.

    No extrapolation, imputation, summing domains, or TDP-to-watts substitution.
    Returns None for gaps, estimated readings, clock reversals, missing endpoints.
    """
    if not sensor or end_ms <= start_ms:
        return None
    points = []
    for sample in samples:
        reading = sample.get("power_watts", {})
        value = next((v["value"] for v in (reading.get("value") or [])
                      if v["id"] == sensor), None)
        points.append((sample["sampled_at_unix_ms"],
                       value if reading.get("kind") == "measured" else None))
    times = [p[0] for p in points]
    if any(a >= b for a, b in zip(times, times[1:])):
        return None
    left = bisect.bisect_right(times, start_ms) - 1
    right = bisect.bisect_left(times, end_ms)
    if left < 0 or right >= len(points):
        return None
    points = points[left:right + 1]
    if any(v is None or not math.isfinite(v) or v < 0 for _, v in points):
        return None
    joules = 0.0
    for (a, x), (b, y) in zip(points, points[1:]):
        if b - a > max_gap_ms:
            return None
        low, high = max(a, start_ms), min(b, end_ms)
        if high <= low:
            continue
        at_low = x + (y - x) * (low - a) / (b - a)
        at_high = x + (y - x) * (high - a) / (b - a)
        joules += (at_low + at_high) / 2 * (high - low) / 1000
    return joules


def output_of(*args):
    try:
        return subprocess.check_output(args, text=True, stderr=subprocess.STDOUT).strip()
    except (OSError, subprocess.CalledProcessError) as error:
        return f"unavailable: {error}"


def source_fingerprint(root):
    # Include untracked implementation files but exclude local-only instructions,
    # roadmap, credentials and build outputs. Git tracks the reproducible base.
    names = output_of("git", "-C", str(root), "ls-files", "--cached", "--others", "--exclude-standard").splitlines()
    digest = hashlib.sha256()
    for name in sorted(names):
        path = root / name
        if name in ("AGENTS.md", "ROADMAP.md") or path.suffix not in (".rs", ".m", ".toml", ".lock", ".py", ".proto"):
            continue
        if path.is_file():
            digest.update(name.encode() + b"\0" + path.read_bytes())
    return digest.hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--worker", default="./target/release/mesh-worker")
    parser.add_argument("--tasks", type=int, default=100)
    parser.add_argument("--interval-ms", type=int, default=250)
    parser.add_argument("--cooldown-secs", type=float, default=60)
    parser.add_argument("--power-sensor", help="exact power_watts.value[].id; no automatic summation")
    parser.add_argument("--power-scope", help="instrument domain (e.g. cpu-package, GPU, whole-system)")
    parser.add_argument("--trial-label", default="performance-only")
    parser.add_argument("--output", required=True)
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    command = args.command[1:] if args.command[:1] == ["--"] else args.command
    if not command or not 1 <= args.tasks <= 1_000_000 or not 100 <= args.interval_ms <= 60_000 or not math.isfinite(args.cooldown_secs) or args.cooldown_secs < 0:
        parser.error("provide a command; tasks 1..1000000; interval 100..60000 ms; finite nonnegative cooldown")
    if bool(args.power_sensor) != bool(args.power_scope):
        parser.error("power-sensor and power-scope must be supplied together")
    root = Path(__file__).resolve().parents[2]
    metadata = {"schema_version": 1, "source_revision": output_of("git", "-C", str(root), "rev-parse", "HEAD"),
                "source_fingerprint_sha256": source_fingerprint(root), "uname": platform.uname()._asdict(),
                "rustc": output_of("rustc", "-Vv"), "cargo": output_of("cargo", "-V"),
                "command": command, "trial_label": args.trial_label, "cooldown_secs": args.cooldown_secs,
                "interval_ms": args.interval_ms, "power_sensor": args.power_sensor, "power_scope": args.power_scope,
                "inventory": json.loads(subprocess.check_output([args.worker, "inspect"], text=True))}
    samples, probes, records, errors = [], [], [], []
    stop = threading.Event()
    stream = subprocess.Popen([args.worker, "telemetry", "--interval-ms", str(args.interval_ms), "--samples", "1000000"],
                              stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)

    def collect():
        try:
            for line in stream.stdout:
                samples.append(json.loads(line))
        except (ValueError, OSError) as error:
            errors.append(str(error))

    def probe():
        # Thread wakeup delay under the workload, not application interaction latency.
        while not stop.is_set():
            before = time.monotonic()
            if stop.wait(0.02):
                break
            probes.append((time.time() * 1000, max(0, (time.monotonic() - before - 0.02) * 1000)))

    reader = threading.Thread(target=collect, daemon=True)
    responder = threading.Thread(target=probe, daemon=True)
    reader.start()
    responder.start()
    try:
        time.sleep(args.cooldown_secs)
        time.sleep(args.interval_ms / 1000 * 2)
        for index in range(args.tasks):
            wall_start, mono_start = time.time() * 1000, time.monotonic()
            result = subprocess.run(command, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=False)
            duration_ms, wall_end = (time.monotonic() - mono_start) * 1000, time.time() * 1000
            records.append({"task_index": index, "start_unix_ms": wall_start, "end_unix_ms": wall_end,
                            "duration_ms": duration_ms, "exit_code": result.returncode})
        # Wait for a trailing sample to bracket the final integration window.
        time.sleep(args.interval_ms / 1000 * 2)
    finally:
        stop.set()
        if stream.poll() is not None:
            errors.append(f"telemetry collector exited before benchmark completion: {stream.returncode}")
        else:
            stream.terminate()
        stream.wait(timeout=10)
        reader.join(timeout=5)
        responder.join(timeout=5)
        stderr = stream.stderr.read().strip()
        if stderr:
            errors.append(stderr)
    if not samples:
        errors.append("no telemetry samples collected")
    for record in records:
        start, end = record["start_unix_ms"], record["end_unix_ms"]
        energy = integrate_power(samples, args.power_sensor, start, end, args.interval_ms * 2.5)
        record["energy_joules"] = energy
        record["energy_kind"] = "derived-from-measured-power" if energy is not None else "unavailable"
        record["energy_uncertainty_joules"] = None
        record["probe_wakeup_p95_ms"] = percentile([v for t, v in probes if start <= t <= end], 0.95)
    successful = [r for r in records if r["exit_code"] == 0]
    duration = sum(r["duration_ms"] for r in successful)
    complete_energy = successful and all(r["energy_joules"] is not None for r in successful)
    joules = sum(r["energy_joules"] for r in successful) if complete_energy else None

    def throughput(part):
        elapsed = sum(r["duration_ms"] for r in part)
        return 1000 * len(part) / elapsed if elapsed else None

    summary = {"completed": len(successful), "failed": len(records) - len(successful),
               "cold_start_tasks_per_second": throughput(successful[:4]),
               "sustained_tasks_per_second": throughput(successful[len(successful) // 2:]),
               "tasks_per_second": 1000 * len(successful) / duration if duration else None,
               "instrumented_tasks": sum(r["energy_joules"] is not None for r in successful),
               "total_joules": joules, "joules_per_task": joules / len(successful) if joules is not None else None,
               "tasks_per_joule": len(successful) / joules if joules else None,
               "probe_wakeup_p95_ms": percentile([v for _, v in probes], 0.95),
               "measurement_uncertainty": "instrument accuracy, sample aliasing and integration error unquantified; thermal causality unproven; energy covers selected sensor domain and includes background load; no extrapolation or missing-data imputation",
               "unavailable_telemetry": sorted({key for sample in samples for key, value in sample.items()
                                                if isinstance(value, dict) and value.get("kind") == "unavailable"})}
    report = {**metadata, "summary": summary, "tasks": records, "telemetry": samples, "collection_errors": errors,
              "note": "Local command experiment; trial-label records the configured experiment, and does not itself enable a scheduler. Retain raw samples. Compare live policies using the same cluster/workload and randomized repeated trials."}
    Path(args.output).write_text(json.dumps(report, indent=2, allow_nan=False) + "\n")
    print(json.dumps(summary, indent=2, allow_nan=False))
    if errors or not records or summary["failed"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
