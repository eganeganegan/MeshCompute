#!/usr/bin/env python3
"""Reproducible multi-process CPU collectives and optional Open MPI comparison."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import platform
import secrets
import socket
import subprocess
import tempfile
import time


def command(args):
    return subprocess.check_output(args, text=True, stderr=subprocess.STDOUT).strip()


def cases(ranks, elements, iterations, warmup, metal=False):
    for count in elements:
        ops = []
        for algorithm in ["linear", "tree", "hierarchical"]:
            ops += [{"operation": "broadcast", "root": 0, "algorithm": algorithm},
                    {"operation": "reduce", "root": 0, "reduction": "sum", "algorithm": algorithm}]
        for algorithm in ["linear", "tree", "ring", "recursive-doubling", "hierarchical"]:
            if algorithm != "recursive-doubling" or ranks & (ranks-1) == 0:
                ops.append({"operation": "all-reduce", "reduction": "sum", "algorithm": algorithm})
        for algorithm in ["linear", "ring", "recursive-doubling"]:
            if algorithm != "recursive-doubling" or ranks & (ranks-1) == 0:
                ops.append({"operation": "all-gather", "algorithm": algorithm})
        ops += [{"operation": "scatter", "root": 0}, {"operation": "gather", "root": 0},
                {"operation": "all-to-all"}]
        if count == elements[0]:
            ops.append({"operation": "barrier"})
        for op in ops:
            if metal and op["operation"] != "all-reduce":
                continue
            yield {"operation": op, "elements": count, "iterations": iterations,
                   "warmup": warmup, "metal": metal}


def manifest(addresses, control, domains=None):
    return {"version": 1, "id": "collective-benchmark", "epoch": secrets.token_hex(16),
            "control_address": control,
            "members": [{"worker_id": f"worker-{rank}", "session": secrets.token_hex(16),
                         "data_address": address, "domain": (domains or ["loopback"]*len(addresses))[rank],
                         "architecture": "launcher-declared"} for rank, address in enumerate(addresses)]}


def source_metadata():
    files = command(["git", "ls-files", "--cached", "--others", "--exclude-standard"]).splitlines()
    digest = hashlib.sha256()
    for name in sorted(set(files)):
        if name in {"AGENTS.md", "ROADMAP.md"} or not Path(name).is_file():
            continue
        digest.update(name.encode()+b"\0"+Path(name).read_bytes()+b"\0")
    cpu = command(["sysctl", "-n", "machdep.cpu.brand_string"]) if platform.system() == "Darwin" else command(["lscpu"])
    return {"revision": command(["git", "rev-parse", "HEAD"]), "source_sha256": digest.hexdigest(),
            "git_status": command(["git", "status", "--short"]), "uname": command(["uname", "-a"]),
            "rustc": command(["rustc", "-Vv"]), "cargo": command(["cargo", "-V"]), "cpu": cpu,
            "memory": command(["sysctl", "-n", "hw.memsize"]) if platform.system() == "Darwin" else Path("/proc/meminfo").read_text(),
            "power": command(["pmset", "-g", "batt"]) if platform.system() == "Darwin" else "operator supplied power-state; no rail instrumentation"}


def launch_local(binary, group, plan, directory):
    group_path = directory / "group.json"
    plan_path = directory / "plan.json"
    group_path.write_text(json.dumps(group)); plan_path.write_text(json.dumps(plan))
    processes, streams = [], []
    token = secrets.token_hex(32)
    try:
        for rank in range(len(group["members"])):
            out = (directory / f"rank-{rank}.jsonl").open("w+")
            err = (directory / f"rank-{rank}.stderr").open("w+")
            streams.append((out, err))
            processes.append(subprocess.Popen([binary, str(group_path), str(rank), str(plan_path)], stdout=out, stderr=err,
                                              env={**os.environ, "MESH_GROUP_TOKEN": token}))
        deadline = time.monotonic() + max(60, len(plan)*(plan[0]["iterations"]+plan[0]["warmup"])*5)
        while any(process.poll() is None for process in processes):
            if any(process.poll() not in (None, 0) for process in processes):
                raise RuntimeError("rank process failed")
            if time.monotonic() > deadline:
                raise TimeoutError("benchmark process deadline exceeded")
            time.sleep(0.02)
        if any(process.returncode for process in processes):
            raise RuntimeError("rank process failed")
        records = []
        for out, _ in streams:
            out.seek(0); records.append([json.loads(line) for line in out])
        return records
    except BaseException as error:
        for _, err in streams:
            err.seek(0); print(err.read(), end="", file=__import__("sys").stderr)
        raise error
    finally:
        for process in processes:
            if process.poll() is None: process.kill()
        for process in processes: process.wait()
        for out, err in streams: out.close(); err.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True)
    parser.add_argument("--ranks", type=int, nargs="+", default=[2, 4])
    parser.add_argument("--elements", type=int, nargs="+", default=[0, 1, 128, 8192, 131072])
    parser.add_argument("--iterations", type=int, default=20)
    parser.add_argument("--warmup", type=int, default=5)
    parser.add_argument("--mpi-binary")
    parser.add_argument("--metal", action="store_true")
    parser.add_argument("--power-state", required=True)
    parser.add_argument("--output", required=True)
    args = parser.parse_args()
    if any(n < 1 or n > 64 for n in args.ranks): parser.error("ranks must be 1..64")
    report = {"schema_version": 1, "environment": source_metadata(), "power_state": args.power_state,
              "command": __import__("sys").argv, "transport": "TCP loopback, two Tokio threads per rank, no TLS", "trials": [], "mpi": []}
    if args.mpi_binary: report["mpi_version"] = command(["mpirun", "--version"])
    for ranks in args.ranks:
        sockets = [socket.socket() for _ in range(ranks+1)]
        try:
            for sock in sockets: sock.bind(("127.0.0.1", 0))
            addresses = [f"127.0.0.1:{sock.getsockname()[1]}" for sock in sockets]
        finally:
            for sock in sockets: sock.close()
        group = manifest(addresses[:-1], addresses[-1])
        plan = list(cases(ranks, args.elements, args.iterations, args.warmup, args.metal))
        with tempfile.TemporaryDirectory(prefix="mesh-collective-") as tmp:
            records = launch_local(str(Path(args.binary).resolve()), group, plan, Path(tmp))
        for i, case in enumerate(plan):
            maximum = [max(rank[i]["samples_ns"][j] for rank in records) for j in range(args.iterations)]
            report["trials"].append({"case": case, "ranks": ranks, "rank_max_samples_ns": maximum,
                                     "rank_records": [rank[i] for rank in records]})
        if args.mpi_binary:
            seen = set()
            for case in plan:
                key = (case["operation"]["operation"], case["elements"])
                if key in seen: continue
                seen.add(key)
                data = command(["mpirun", "--oversubscribe", "--bind-to", "none", "-n", str(ranks),
                                str(Path(args.mpi_binary).resolve()), key[0], str(key[1]), str(args.iterations), str(args.warmup)])
                report["mpi"].append(json.loads(data))
        Path(args.output).write_text(json.dumps(report, indent=2)+"\n")
    print(args.output)


if __name__ == "__main__": main()
