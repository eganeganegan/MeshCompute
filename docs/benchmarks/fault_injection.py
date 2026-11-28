#!/usr/bin/env python3
"""Repeat Mesh's process fault tests and summarize their observations."""

import argparse
import json
from pathlib import Path
import platform
import statistics
import subprocess
import sys


ROOT = Path(__file__).resolve().parents[2]


def command_output(*args):
    return subprocess.check_output(args, cwd=ROOT, text=True).strip()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--iterations", type=int, default=3)
    args = parser.parse_args()
    if args.iterations < 1:
        parser.error("--iterations must be at least 1")

    environment = {
        "revision": command_output("git", "rev-parse", "HEAD"),
        "dirty": bool(command_output("git", "status", "--porcelain")),
        "platform": platform.platform(),
        "rustc": command_output("rustc", "--version"),
    }
    samples = {}
    for _ in range(args.iterations):
        run = subprocess.run(
            [
                "cargo", "test", "--release", "--locked", "-p", "mesh",
                "--test", "cluster", "fault_", "--", "--nocapture", "--test-threads=1",
            ],
            cwd=ROOT,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            check=False,
        )
        if run.returncode:
            print(run.stdout, file=sys.stderr)
            return run.returncode
        observed = set()
        for line in run.stdout.splitlines():
            start = line.find('{"scenario":')
            if start < 0:
                continue
            sample, _ = json.JSONDecoder().raw_decode(line[start:])
            scenario = sample.pop("scenario")
            observed.add(scenario)
            samples.setdefault(scenario, []).append(sample)
        expected = {
            "partition_and_controller_crash",
            "worker_kill_corrupt_checkpoint",
            "interrupted_upload",
            "duplicate_delayed_messages",
            "drain_restore_and_remove",
        }
        if observed != expected:
            raise RuntimeError(f"Unexpected fault scenarios: {sorted(observed)}")

    results = {}
    for scenario, runs in samples.items():
        succeeded = sum(run["succeeded"] for run in runs)
        submitted = sum(run["submitted"] for run in runs)
        results[scenario] = {
            "succeeded": succeeded,
            "submitted": submitted,
            "completion_rate": succeeded / submitted,
            "samples": runs,
        }
        for metric in ("recovery_ms", "completion_ms", "lost_steps"):
            values = [run[metric] for run in runs if metric in run]
            if values:
                results[scenario][f"median_{metric}"] = statistics.median(values)

    print(json.dumps({"environment": environment, "scenarios": results}, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
