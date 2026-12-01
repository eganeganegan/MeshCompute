#!/usr/bin/env python3
"""Measure release binding boundaries; no network or remote kernel is timed."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import platform
import statistics
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[2]


def run(args, **kw):
    return subprocess.check_output(
        [str(x) for x in args],
        cwd=ROOT,
        text=True,
        stderr=subprocess.PIPE,
        timeout=600,
        **kw,
    ).strip()


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--python", default=sys.executable)
    p.add_argument("--julia", required=True)
    p.add_argument("--power-state", required=True)
    p.add_argument("--output", required=True)
    p.add_argument("--allow-dirty", action="store_true")
    args = p.parse_args()
    status = run(["git", "status", "--short"])
    if status and not args.allow_dirty:
        raise RuntimeError("measurements require a clean committed source")
    target = ROOT / "target/release"
    library = target / (
        "libmeshffi.dylib" if sys.platform == "darwin" else "libmeshffi.so"
    )
    env = {**os.environ, "MESH_LIBRARY": str(library)}
    report = {
        "schema_version": 1,
        "revision": run(["git", "rev-parse", "HEAD"]),
        "git_status": status,
        "command": sys.argv,
        "power_state": args.power_state,
        "uname": run(["uname", "-a"]),
        "rustc": run(["rustc", "-Vv"]),
        "cargo": run(["cargo", "-V"]),
        "cpp": run(["c++", "--version"]),
        "python": run([args.python, "--version"]),
        "julia": run([args.julia, "--version"]),
        "platform": platform.platform(),
        "library_sha256": hashlib.sha256(library.read_bytes()).hexdigest(),
        "rows": [],
    }
    if sys.platform == "darwin":
        report["power"] = run(["pmset", "-g", "batt"])
        report["cpu"] = run(["sysctl", "-n", "machdep.cpu.brand_string"])
    else:
        report["cpu"] = run(["lscpu"])
        report["load"] = Path("/proc/loadavg").read_text()
    with tempfile.TemporaryDirectory(prefix="mesh-binding-bench-") as tmp:
        cpp = Path(tmp) / "overhead"
        run(
            [
                "c++",
                "-std=c++17",
                "-O3",
                "-Wall",
                "-Wextra",
                "-Werror",
                ROOT / "bindings/bench/overhead.cpp",
                "-I",
                ROOT / "include",
                "-L",
                target,
                "-lmeshffi",
                "-Wl,-rpath," + str(target),
                "-o",
                cpp,
            ]
        )
        programs = [
            [target / "examples/overhead"],
            [cpp],
            [args.python, ROOT / "bindings/bench/overhead.py"],
            [
                args.julia,
                "--startup-file=no",
                "--project=" + str(ROOT / "bindings/julia"),
                ROOT / "bindings/bench/overhead.jl",
            ],
        ]
        for program in programs:
            for op, size, count in [
                ("version", 0, 100000),
                ("echo", 0, 128),
                ("echo", 1024, 128),
                ("echo", 65536, 128),
                ("echo", 1048576, 64),
            ]:
                row = json.loads(run([*program, op, size, count], env=env))
                row["p50_batch_ns"] = statistics.median(row["batch_mean_ns"])
                report["rows"].append(row)
        for size in [0, 1024, 65536, 1048576]:
            row = json.loads(
                run(
                    [
                        args.python,
                        ROOT / "bindings/bench/overhead.py",
                        "async-echo",
                        size,
                        64,
                    ],
                    env=env,
                )
            )
            row["p50_batch_ns"] = statistics.median(row["batch_mean_ns"])
            report["rows"].append(row)
    Path(args.output).write_text(json.dumps(report, indent=2) + "\n")
    print(args.output)


if __name__ == "__main__":
    main()
