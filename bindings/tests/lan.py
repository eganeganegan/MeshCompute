#!/usr/bin/env python3
"""Verify Python ARM64 / C++ x86-64 bindings over mutually authenticated TLS."""

import argparse
import importlib.util
import json
import os
from pathlib import Path
import secrets
import shlex
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[2]


def command(args):
    return subprocess.check_output(
        [str(x) for x in args], cwd=ROOT, text=True, stderr=subprocess.PIPE, timeout=120
    ).strip()


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--remote", default="anthony@mint-lan")
    p.add_argument("--remote-repo", required=True)
    p.add_argument("--local-ip", required=True)
    p.add_argument("--remote-ip", required=True)
    p.add_argument("--port", type=int, default=35690)
    p.add_argument("--output", required=True)
    args = p.parse_args()

    def ssh(argv):
        return command(["ssh", "-o", "BatchMode=yes", args.remote, shlex.join(argv)])

    revision = command(["git", "rev-parse", "HEAD"])
    if revision != ssh(["git", "-C", args.remote_repo, "rev-parse", "HEAD"]):
        raise RuntimeError("push and fast-forward the same source revision first")
    if command(["git", "status", "--porcelain"]) or ssh(
        ["git", "-C", args.remote_repo, "status", "--porcelain"]
    ):
        raise RuntimeError("both source checkouts must be clean")
    # Reuse the collective suite's certificate setup, not a second TLS implementation.
    sys.dont_write_bytecode = True
    sys.path.insert(0, str(ROOT / "docs/benchmarks/collectives"))
    spec = importlib.util.spec_from_file_location(
        "collective_lan", ROOT / "docs/benchmarks/collectives/lan.py"
    )
    helper = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(helper)
    report = {
        "revision": revision,
        "transport": "direct peer TCP/mutual TLS LAN",
        "local_uname": command(["uname", "-a"]),
        "remote_uname": ssh(["uname", "-a"]),
        "local_python": sys.version,
        "remote_cpp": ssh(["c++", "--version"]),
        "command": sys.argv,
        "checks": ["tagged f64 message", "distributed 2x2 transpose/gather"],
    }
    with tempfile.TemporaryDirectory(prefix="mesh-binding-lan-") as temporary:
        root = Path(temporary)
        helper.certificates(root)
        remote = ssh(["mktemp", "-d", "/tmp/mesh-binding-lan-XXXXXXXX"])
        children = []
        streams = []
        try:
            command(
                [
                    "scp",
                    root / "ca.pem",
                    root / "remote.pem",
                    root / "remote.key",
                    f"{args.remote}:{remote}/",
                ]
            )
            manifest = {
                "version": 1,
                "id": "binding-tls-lan",
                "epoch": secrets.token_hex(16),
                "control_address": f"{args.local_ip}:{args.port + 2}",
                "members": [
                    {
                        "worker_id": "mac-python",
                        "session": secrets.token_hex(16),
                        "domain": "mac",
                        "architecture": "aarch64",
                        "data_address": f"{args.local_ip}:{args.port}",
                    },
                    {
                        "worker_id": "mint-cpp",
                        "session": secrets.token_hex(16),
                        "domain": "mint",
                        "architecture": "x86_64",
                        "data_address": f"{args.remote_ip}:{args.port + 1}",
                    },
                ],
            }
            token = secrets.token_hex(32)
            for rank, directory, name in [
                (0, str(root), "local"),
                (1, remote, "remote"),
            ]:
                config = {
                    "manifest": manifest,
                    "rank": rank,
                    "token": token,
                    "timeout_ms": 20000,
                    "capacity": {
                        "weight": 1.0,
                        "memory_bytes": 67108864,
                        "basis": "explicit mixed architecture test",
                    },
                    "tls": {
                        "ca": directory + "/ca.pem",
                        "certificate": directory + f"/{name}.pem",
                        "key": directory + f"/{name}.key",
                    },
                }
                path = root / f"rank-{rank}.json"
                path.write_text(
                    json.dumps({"api_version": 1, "op": "group_join", "config": config})
                )
                path.chmod(0o600)
            command(
                ["scp", root / "rank-1.json", f"{args.remote}:{remote}/rank-1.json"]
            )
            target = args.remote_repo + "/target/debug"
            ssh(
                [
                    "c++",
                    "-std=c++17",
                    "-O2",
                    "-Wall",
                    "-Wextra",
                    "-Werror",
                    args.remote_repo + "/bindings/tests/cpp_client.cpp",
                    "-I",
                    args.remote_repo + "/include",
                    "-L",
                    target,
                    "-lmeshffi",
                    "-Wl,-rpath," + target,
                    "-o",
                    remote + "/cpp-client",
                ]
            )
            commands = [
                [
                    sys.executable,
                    str(ROOT / "bindings/tests/python_client.py"),
                    "--group",
                    str(root / "rank-0.json"),
                    "0",
                ],
                [
                    "ssh",
                    "-o",
                    "BatchMode=yes",
                    args.remote,
                    shlex.join(
                        [
                            remote + "/cpp-client",
                            "--group",
                            remote + "/rank-1.json",
                            "1",
                        ]
                    ),
                ],
            ]
            for rank, argv in enumerate(commands):
                stream = open(root / f"rank-{rank}.log", "w+")
                streams.append(stream)
                children.append(
                    subprocess.Popen(
                        argv,
                        cwd=ROOT,
                        env={**os.environ, "PYTHONDONTWRITEBYTECODE": "1"},
                        stdin=subprocess.DEVNULL,
                        stdout=stream,
                        stderr=subprocess.STDOUT,
                    )
                )
            for child in children:
                if child.wait(timeout=45):
                    raise RuntimeError("mixed architecture binding rank failed")
            report["rank_output"] = []
            for stream in streams:
                stream.seek(0)
                report["rank_output"].append(stream.read())
            report["manifest"] = manifest
            report["result"] = "passed"
            Path(args.output).write_text(json.dumps(report, indent=2) + "\n")
        except BaseException as error:
            report["failure"] = str(error)
            report["rank_output"] = []
            for stream in streams:
                stream.flush()
                stream.seek(0)
                report["rank_output"].append(stream.read())
            Path(args.output).write_text(json.dumps(report, indent=2) + "\n")
            raise
        finally:
            for child in children:
                if child.poll() is None:
                    child.kill()
                child.wait()
            for stream in streams:
                stream.close()
            ssh(["rm", "-rf", "--", remote])
    print(args.output)


if __name__ == "__main__":
    main()
