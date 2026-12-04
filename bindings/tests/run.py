#!/usr/bin/env python3
"""Build and test installed Python, Julia, C and C++ clients on real worker processes."""

import argparse
import json
import os
from pathlib import Path
import secrets
import shutil
import socket
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[2]


def command(argv, **kwargs):
    result = subprocess.run(
        [str(x) for x in argv],
        cwd=ROOT,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        timeout=kwargs.pop("timeout", 180),
        **kwargs,
    )
    if result.returncode:
        raise RuntimeError(f"command failed: {argv}\n{result.stdout}")
    return result.stdout


def port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class Processes:
    def __init__(self, root):
        self.root = root
        self.children = []

    def start(self, args, env, name):
        out = open(self.root / (name + ".stdout"), "w")
        err = open(self.root / (name + ".stderr"), "w")
        process = subprocess.Popen(
            [str(x) for x in args],
            cwd=ROOT,
            env=env,
            stdin=subprocess.DEVNULL,
            stdout=out,
            stderr=err,
        )
        out.close()
        err.close()
        self.children.append(process)
        return process

    def close(self):
        for p in self.children:
            if p.poll() is None:
                p.terminate()
        deadline = time.monotonic() + 5
        for p in self.children:
            try:
                p.wait(timeout=max(0.01, deadline - time.monotonic()))
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait()


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--profile", choices=["debug", "release"], default="debug")
    p.add_argument("--python", default=sys.executable)
    p.add_argument("--julia", default=shutil.which("julia"))
    p.add_argument("--skip-build", action="store_true")
    p.add_argument("--skip-julia", action="store_true")
    args = p.parse_args()
    target = ROOT / "target" / args.profile
    extra = ["--release"] if args.profile == "release" else []
    if not args.skip_build:
        print(
            command(
                ["cargo", "build", "--locked", "-p", "mesh", "-p", "mesh-ffi", *extra]
            ),
            end="",
        )
    library = target / (
        "libmeshffi.dylib" if sys.platform == "darwin" else "libmeshffi.so"
    )
    with tempfile.TemporaryDirectory(prefix="mesh-language-tests-") as temporary:
        root = Path(temporary)
        env = {
            **os.environ,
            "MESH_OPERATOR_TOKEN": secrets.token_hex(32),
            "MESH_WORKER_TOKEN": secrets.token_hex(32),
            "MESH_LIBRARY": str(library),
            "PYTHONDONTWRITEBYTECODE": "1",
        }
        for name in ["MESH_CA", "MESH_MEMORY_BYTES", "MESH_GPU_MEMORY_BYTES"]:
            env.pop(name, None)
        endpoint = f"http://127.0.0.1:{port()}"
        env["MESH_TEST_ENDPOINT"] = endpoint
        c = root / "c-client"
        cpp = root / "cpp-client"
        flags = [
            "-I",
            str(ROOT / "include"),
            "-L",
            str(target),
            "-lmeshffi",
            "-Wl,-rpath," + str(target),
        ]
        print(
            command(
                [
                    "cc",
                    "-std=c11",
                    "-O2",
                    "-Wall",
                    "-Wextra",
                    "-Werror",
                    ROOT / "bindings/tests/c_client.c",
                    *flags,
                    "-o",
                    c,
                ]
            ),
            end="",
        )
        print(
            command(
                [
                    "c++",
                    "-std=c++17",
                    "-O2",
                    "-Wall",
                    "-Wextra",
                    "-Werror",
                    ROOT / "bindings/tests/cpp_client.cpp",
                    *flags,
                    "-o",
                    cpp,
                ]
            ),
            end="",
        )
        # The explicit deployment code is a regular installed module in the isolated test venv.
        site = Path(
            command(
                [
                    args.python,
                    "-c",
                    'import sysconfig; print(sysconfig.get_paths()["purelib"])',
                ]
            ).strip()
        )
        module = site / "mesh_binding_test_operations.py"
        module.write_text("def square(value): return value * value\n")
        lock = root / "requirements.lock"
        lock.write_text("meshcompute==1.0.0\n")
        manifest = root / "deployment.json"
        env["MESH_TEST_DEPLOYMENT"] = str(manifest)
        print(
            command(
                [
                    args.python,
                    "-c",
                    'import meshcompute as m,sys; m.write_manifest(sys.argv[1],{"square":"mesh_binding_test_operations:square"},distributions=["meshcompute"],lockfile=sys.argv[2])',
                    manifest,
                    lock,
                ],
                env=env,
            ),
            end="",
        )
        processes = Processes(root)
        try:
            processes.start(
                [
                    target / "mesh",
                    "controller",
                    "start",
                    "--listen",
                    endpoint.removeprefix("http://"),
                    "--db",
                    root / "controller.db",
                    "--artifact-store",
                    root / "artifacts",
                ],
                env,
                "controller",
            )
            for rank in range(2):
                processes.start(
                    [
                        target / "mesh",
                        "worker",
                        "start",
                        "--controller",
                        endpoint,
                        "--name",
                        f"binding-{rank}",
                        "--identity",
                        root / f"worker-{rank}.key",
                        "--cache-dir",
                        root / f"cache-{rank}",
                        "--cpu-slots",
                        "1",
                        "--max-concurrency",
                        "1",
                        "--no-benchmark",
                    ],
                    env,
                    f"worker-{rank}",
                )
            deadline = time.monotonic() + 30
            probe = """import meshcompute as m,os,sys
try:
 c=m.connect(os.environ['MESH_TEST_ENDPOINT']); print(sum(w['online'] for w in c.workers()))
except (m.ConnectionError,TimeoutError): sys.exit(75)
"""
            while True:
                if any(child.poll() is not None for child in processes.children):
                    raise RuntimeError("controller or worker exited during startup")
                result = subprocess.run(
                    [args.python, "-c", probe],
                    env=env,
                    text=True,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                    timeout=10,
                )
                if result.returncode == 0:
                    if int(result.stdout.strip()) == 2:
                        break
                elif result.returncode != 75:
                    raise RuntimeError("readiness probe failed: " + result.stdout)
                if time.monotonic() > deadline:
                    raise TimeoutError("workers not ready")
                time.sleep(0.1)
            for program in [
                [args.python, ROOT / "bindings/tests/python_client.py"],
                [c, endpoint],
                [cpp, endpoint],
            ]:
                print(command(program, env=env, timeout=180), end="")
            languages = {
                "c": [str(c)],
                "cpp": [str(cpp)],
                "python": [args.python, str(ROOT / "bindings/tests/python_client.py")],
            }
            if not args.skip_julia:
                if not args.julia:
                    raise RuntimeError(
                        "Julia required unless --skip-julia explicitly records a verification gap"
                    )
                print(
                    command(
                        [
                            args.julia,
                            "--startup-file=no",
                            "--project=" + str(ROOT / "bindings/julia"),
                            ROOT / "bindings/julia/test/runtests.jl",
                        ],
                        env=env,
                        timeout=180,
                    ),
                    end="",
                )
                languages["julia"] = [
                    args.julia,
                    "--startup-file=no",
                    "--project=" + str(ROOT / "bindings/julia"),
                    str(ROOT / "bindings/julia/test/group.jl"),
                ]
            pairs = [("python", "python"), ("c", "python"), ("cpp", "c")] + (
                [("cpp", "julia"), ("python", "julia")] if "julia" in languages else []
            )
            for left, right in pairs:
                sockets = [socket.socket() for _ in range(3)]
                for s in sockets:
                    s.bind(("127.0.0.1", 0))
                addresses = [f"127.0.0.1:{s.getsockname()[1]}" for s in sockets]
                for s in sockets:
                    s.close()
                group = {
                    "version": 1,
                    "id": "cross-language",
                    "epoch": secrets.token_hex(16),
                    "control_address": addresses[2],
                    "members": [
                        {
                            "worker_id": f"rank-{r}",
                            "session": secrets.token_hex(16),
                            "domain": "loopback",
                            "architecture": "native",
                            "data_address": addresses[r],
                        }
                        for r in range(2)
                    ],
                }
                token = secrets.token_hex(32)
                children = []
                for rank, language in enumerate([left, right]):
                    config = {
                        "manifest": group,
                        "rank": rank,
                        "token": token,
                        "capacity": {
                            "weight": 1.0,
                            "memory_bytes": 67108864,
                            "basis": "explicit cross-language test",
                        },
                        "timeout_ms": 20000,
                    }
                    if left == right == "python":
                        config["raw_collective"] = True
                    path = root / f"{left}-{right}-{rank}.json"
                    path.write_text(
                        json.dumps(
                            {"api_version": 1, "op": "group_join", "config": config}
                        )
                    )
                    path.chmod(0o600)
                    children.append(
                        processes.start(
                            [*languages[language], "--group", path, str(rank)],
                            env,
                            f"{left}-{right}-{rank}",
                        )
                    )
                for child in children:
                    code = child.wait(timeout=45)
                    if code:
                        raise RuntimeError(f"mixed {left}/{right} group failed")
                print(
                    f"{left}/{right}: tagged messages and distributed transpose passed"
                )
        except BaseException:
            for path in root.glob("*.stderr"):
                if path.stat().st_size:
                    print(path.name, path.read_text(), file=sys.stderr)
            raise
        finally:
            processes.close()
            module.unlink(missing_ok=True)


if __name__ == "__main__":
    main()
