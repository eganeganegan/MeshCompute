#!/usr/bin/env python3
"""Reproducible loopback monitoring comparison; no third-party Python packages.

Timings include operator submission/inspection overhead. This is a small native
batch fixture, not an isolated kernel/dispatch microbenchmark or universal SLA.
"""
import argparse
import contextlib
import hashlib
import json
import os
from pathlib import Path
import platform
import secrets
import statistics
import subprocess
import sys
import tempfile
import time
import urllib.request


class Cluster:
    def __init__(self, binary, dashboard=False, tasks=16, iterations=1_000_000):
        self.processes = []
        try:
            self.initialize(binary, dashboard, tasks, iterations)
        except BaseException:
            self.close()
            raise

    def initialize(self, binary, dashboard, tasks, iterations):
        self.directory = tempfile.TemporaryDirectory(prefix="mesh-monitor-benchmark-")
        self.processes = []
        self.binary = str(Path(binary).resolve())
        self.tasks = tasks
        self.iterations = iterations
        self.environment = {**os.environ, "MESH_OPERATOR_TOKEN": secrets.token_hex(32),
                            "MESH_WORKER_TOKEN": secrets.token_hex(32), "RUST_LOG": "mesh=info"}
        self.environment.pop("MESH_CA", None)
        self.environment.pop("MESH_OTEL", None)
        self.controller = self.start(["controller", "start", "--listen", "127.0.0.1:0"])
        self.url = self.controller.stdout.readline().strip()
        if not self.url.startswith("http://127.0.0.1:"):
            raise RuntimeError("controller failed to bind")
        self.environment["MESH_CONTROLLER"] = self.url
        self.start(["worker", "start", "--name", "monitor-benchmark", "--cpu-slots", "4",
                    "--max-concurrency", "4", "--no-benchmark"])
        self.until(lambda: any(w["online"] for w in self.command(["nodes"])))
        self.gateway = None
        if dashboard:
            self.gateway = self.start(["monitor", "web", "--listen", "127.0.0.1:0"])
            self.gateway_url = self.gateway.stdout.readline().strip()
            request = urllib.request.Request(self.gateway_url + "/api/events",
                        headers={"Authorization": "Bearer " + self.environment["MESH_OPERATOR_TOKEN"]})
            self.stream = urllib.request.urlopen(request, timeout=10)
            # One actual browser-equivalent subscriber; every subsequent update
            # is drained by a background thread so connection backpressure is real.
            import threading
            def drain():
                with contextlib.suppress(OSError, ValueError):
                    while self.stream.readline():
                        pass
            threading.Thread(target=drain, daemon=True).start()

    def start(self, arguments):
        process = subprocess.Popen([self.binary, *arguments], cwd=self.directory.name,
                    env=self.environment, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)
        self.processes.append(process)
        return process

    def command(self, arguments):
        result = subprocess.run([self.binary, *arguments], cwd=self.directory.name,
                    env=self.environment, capture_output=True, text=True, check=True, timeout=15)
        return json.loads(result.stdout)

    def until(self, predicate):
        deadline = time.monotonic() + 120
        while time.monotonic() < deadline:
            result = predicate()
            if result:
                return result
            time.sleep(0.05)
        raise TimeoutError("runtime did not reach expected state")

    def measure(self):
        # Consume CPU in a preinstalled native Python command, without artificial sleeps.
        code = "import math; print(sum(math.sqrt(i) for i in range(%d)))" % self.iterations
        start = time.monotonic()
        ids = [self.command(["submit", "--", sys.executable, "-c", code])["id"] for _ in range(self.tasks)]
        def finished():
            jobs = self.command(["jobs", "--limit", "100"])
            observed = {j["id"]: j for j in jobs if j["id"] in ids}
            if len(observed) == len(ids) and all(j["state"] == "succeeded" for j in observed.values()):
                return list(observed.values())
            failed = [j for j in observed.values() if j["state"] in ("failed", "lost", "cancelled")]
            if failed:
                raise RuntimeError(f"workload failed: {failed}")
            return None
        jobs = self.until(finished)
        elapsed = time.monotonic() - start
        rss = subprocess.check_output(["ps", "-o", "rss=", "-p", ",".join(str(p.pid) for p in self.processes)], text=True)
        return {"elapsed_seconds": elapsed, "completed_tasks": len(jobs),
                "task_duration_ms": [j["result"]["duration_ms"] for j in jobs],
                "rss_kib_at_completion": [int(line) for line in rss.splitlines()]}

    def close(self):
        for process in reversed(self.processes):
            process.terminate()
        for process in reversed(self.processes):
            try:
                process.wait(timeout=8)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
        if hasattr(self, "stream"):
            self.stream.close()
        if hasattr(self, "directory"):
            self.directory.cleanup()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mesh", required=True)
    parser.add_argument("--baseline-mesh", help="optional pre-monitoring binary built with the same profile/toolchain")
    parser.add_argument("--baseline-revision")
    parser.add_argument("--tasks", type=int, default=16)
    parser.add_argument("--iterations", type=int, default=1_000_000)
    parser.add_argument("--samples", type=int, default=3)
    parser.add_argument("--preview", action="store_true", help="keep a real worker/controller/dashboard running for manual QA")
    args = parser.parse_args()
    if not 1 <= args.tasks <= 100 or not 1 <= args.samples <= 20 or args.iterations <= 0:
        parser.error("tasks 1..100, samples 1..20, iterations > 0 required")
    if args.baseline_mesh and not args.baseline_revision:
        parser.error("--baseline-revision is required with --baseline-mesh")
    if args.preview:
        cluster = Cluster(args.mesh, dashboard=True, tasks=args.tasks, iterations=args.iterations)
        try:
            cluster.measure()
            print(json.dumps({"url": cluster.gateway_url, "operator_token": cluster.environment["MESH_OPERATOR_TOKEN"]}), flush=True)
            while True:
                time.sleep(1)
        finally:
            cluster.close()
        return
    trials = []
    modes = [("runtime", args.mesh, False), ("dashboard_stream", args.mesh, True)]
    if args.baseline_mesh:
        modes.insert(0, ("baseline", args.baseline_mesh, False))
    for sample in range(args.samples):
        for name, binary, dashboard in (modes if sample % 2 == 0 else list(reversed(modes))):
            cluster = Cluster(binary, dashboard=dashboard, tasks=args.tasks, iterations=args.iterations)
            try:
                result = cluster.measure()
                result.update(mode=name, sample=sample)
                trials.append(result)
            finally:
                cluster.close()
    medians = {name: statistics.median(t["elapsed_seconds"] for t in trials if t["mode"] == name) for name, _, _ in modes}
    revision = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
    dirty = bool(subprocess.check_output(["git", "status", "--porcelain"]))
    report = {"schema_version": 1, "source_revision": revision, "dirty_worktree": dirty,
              "baseline_revision": args.baseline_revision, "environment": platform.uname()._asdict(),
              "rustc": subprocess.check_output(["rustc", "-Vv"], text=True),
              "cargo": subprocess.check_output(["cargo", "-V"], text=True).strip(),
              "python": sys.version, "conditions": vars(args), "trials": trials, "median_seconds": medians,
              "binary_sha256": hashlib.sha256(Path(args.mesh).read_bytes()).hexdigest(),
              "dashboard_incremental_percent": (medians["dashboard_stream"] / medians["runtime"] - 1) * 100,
              "limits": "Loopback native batch includes CLI/control costs; one SSE subscriber, 2-second samples, 4 worker slots, fresh SQLite/cache each trial. RSS is a point sample, not a high-water mark. No GPU or distributed throughput conclusion."}
    if "baseline" in medians:
        report["runtime_vs_baseline_percent"] = (medians["runtime"] / medians["baseline"] - 1) * 100
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
