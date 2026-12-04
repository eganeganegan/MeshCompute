#!/usr/bin/env python3
"""Run optical-digits equivalence and placement experiments over real Mesh transports."""

import argparse
import hashlib
import ipaddress
import json
import os
import platform
import re
import secrets
import select
import shlex
import subprocess
import sys
import tempfile
import time
from contextlib import ExitStack
from pathlib import Path

import numpy as np
from ml_worker import require, sha, shard_data, write_json
from pipeline import fetch

APP = Path(__file__).resolve().parent
REPO = APP.parents[1]


def command(argv, **kwargs):
    result = subprocess.run(
        list(map(str, argv)),
        capture_output=True,
        text=True,
        timeout=180,
        check=False,
        **kwargs,
    )
    if result.returncode:
        raise RuntimeError(f"{Path(argv[0]).name} failed: {result.stderr[-4000:]}")
    return result.stdout.strip()


def secret(path, value):
    path.touch(mode=0o600, exist_ok=False)
    path.write_text(value)


def certificates(root, address):
    config = root / "tls.cnf"
    config.write_text(
        "[req]\nprompt=no\ndistinguished_name=dn\nx509_extensions=ca\n"
        "[dn]\nCN=Mesh ML validation CA\n[ca]\nbasicConstraints=critical,CA:TRUE\n"
        "keyUsage=critical,keyCertSign,cRLSign\n[peer]\nbasicConstraints=critical,CA:FALSE\n"
        "keyUsage=digitalSignature,keyEncipherment\nextendedKeyUsage=serverAuth,clientAuth\n"
        f"subjectAltName=DNS:mesh-collective,IP:{address}\n"
    )
    command(
        [
            "openssl",
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-keyout",
            "ca.key",
            "-out",
            "ca.pem",
            "-days",
            "1",
            "-config",
            config,
        ],
        cwd=root,
    )
    for peer in ("local", "other"):
        command(
            [
                "openssl",
                "req",
                "-newkey",
                "rsa:2048",
                "-nodes",
                "-keyout",
                peer + ".key",
                "-out",
                peer + ".csr",
                "-subj",
                "/CN=" + peer,
            ],
            cwd=root,
        )
        command(
            [
                "openssl",
                "x509",
                "-req",
                "-in",
                peer + ".csr",
                "-CA",
                "ca.pem",
                "-CAkey",
                "ca.key",
                "-CAcreateserial",
                "-out",
                peer + ".pem",
                "-days",
                "1",
                "-extfile",
                config,
                "-extensions",
                "peer",
            ],
            cwd=root,
        )


class Lab:
    def __init__(self, args, root, stack):
        self.args, self.root, self.stack = args, root, stack
        self.output = args.output.resolve()
        self.source = REPO
        self.local_script = APP
        self.other_script = (
            Path(args.remote_repo) / APP.relative_to(REPO) if args.remote else APP
        )
        self.local_ip = str(ipaddress.IPv4Address(args.local_ip))
        self.other_ip = str(ipaddress.IPv4Address(args.remote_ip))
        self.addresses = [self.local_ip, self.other_ip]
        self.other_python = args.remote_python if args.remote else sys.executable
        self.other_mesh = args.remote_mesh if args.remote else str(args.mesh.resolve())
        self.other_root = (
            Path(self.remote(["mktemp", "-d", "/tmp/mesh-ml-peer-XXXXXXXX"]))
            if args.remote
            else root / "peer"
        )
        if args.remote:
            require(
                re.fullmatch(r"/tmp/mesh-ml-peer-[A-Za-z0-9]+", str(self.other_root)),
                "invalid remote temporary directory",
            )
            self.stack.callback(self.remote, ["rm", "-rf", "--", self.other_root])
        else:
            self.other_root.mkdir(mode=0o700)

    def remote_argv(self, argv):
        return [
            "ssh",
            "-o",
            "BatchMode=yes",
            self.args.remote,
            shlex.join(map(str, argv)),
        ]

    def remote(self, argv, **kwargs):
        return command(self.remote_argv(argv) if self.args.remote else argv, **kwargs)

    def to_peer(self, *paths):
        if self.args.remote:
            command(["scp", *paths, f"{self.args.remote}:{self.other_root}/"])
        else:
            import shutil

            for path in paths:
                shutil.copy2(path, self.other_root / path.name)

    def child(self, argv, log, *, peer=False, **kwargs):
        child = subprocess.Popen(
            self.remote_argv(argv)
            if peer and self.args.remote
            else list(map(str, argv)),
            stdout=kwargs.pop("stdout", log),
            stderr=log,
            text=True,
            **kwargs,
        )
        self.stack.callback(stop, child)
        return child

    def environment(self):
        revision = command(["git", "rev-parse", "HEAD"], cwd=self.source)
        if self.args.remote:
            git = ["git", "-C", self.args.remote_repo]
            require(
                self.remote([*git, "rev-parse", "HEAD"]) == revision,
                "both hosts must check out the same revision",
            )
            require(
                not command(["git", "status", "--porcelain"], cwd=self.source)
                and not self.remote([*git, "status", "--porcelain"]),
                "both source checkouts must be clean",
            )
        return {
            "revision": revision,
            "local": host_metadata(command),
            "other": host_metadata(self.remote),
            "local_python": sys.version,
            "other_python": self.remote([self.other_python, "-VV"]),
            "mesh_sha256": sha(self.args.mesh.resolve()),
            "peer_mesh_sha256": self.remote(
                [
                    self.other_python,
                    "-c",
                    "import hashlib,sys; f=open(sys.argv[1],'rb'); print('sha256:'+hashlib.file_digest(f,'sha256').hexdigest())",
                    self.other_mesh,
                ]
            ),
            "conditions": self.args.conditions,
            "command": sys.argv,
        }

    def sync(self, data, report):
        self.to_peer(data)
        self.arch = [platform.machine(), self.remote(["uname", "-m"])]
        ref = []
        for threads in (1, 2, 4):
            name = f"baseline-{threads}"
            argv = [
                sys.executable,
                APP / "sync_train.py",
                data,
                "--output",
                self.output / name,
                "--epochs",
                self.args.epochs,
                "--threads",
                threads,
            ]
            ref.append((name, json.loads(command(argv))))
        name, baseline = min(ref, key=lambda item: item[1]["seconds"])
        reference = self.output / name / "weights.npz"
        report["synchronous"] = {
            "single_machine": dict(ref),
            "reference": name,
            "cases": {},
        }
        for name, extra in (
            ("equal", ["--shares", "1", "1", "--micro", "128"]),
            ("unequal-accumulated", ["--shares", "3", "1", "--micro", "32"]),
            ("unequal-overlap", ["--shares", "3", "1", "--micro", "32", "--overlap"]),
            ("straggler", ["--shares", "3", "1", "--micro", "32", "--delay-ms", "8"]),
        ):
            result, files = self.sync_case(data, name, extra)
            errors = [weight_error(reference, path) for path in files]
            rank_error = weight_error(*files)
            require(
                max(errors) < 2e-5 and rank_error < 1e-7,
                f"{name}: parameters disagree with reference: {errors}, {rank_error}",
            )
            for record in result:
                require(
                    record["dataset_sha256"] == baseline["dataset_sha256"],
                    "rank used different data",
                )
                require(
                    len(record["epochs"]) == len(baseline["epochs"]),
                    "epoch count differs",
                )
                require(
                    all(
                        abs(a["cross_entropy"] - b["cross_entropy"]) < 1e-5
                        for a, b in zip(record["epochs"], baseline["epochs"])
                    ),
                    "validation loss diverged",
                )
            require(
                sum(item["samples_rank"] for item in result)
                == baseline["samples_global"],
                "samples were lost",
            )
            report["synchronous"]["cases"][name] = {
                "ranks": result,
                "max_weight_error_against_autograd": errors,
                "max_weight_error_between_ranks": rank_error,
            }
            write_json(self.output / "report.json", report)

    def sync_case(self, data, name, extra):
        port = self.args.port
        epoch = secrets.token_hex(16)
        manifest = {
            "version": 1,
            "id": "mesh-optical-digits",
            "epoch": epoch,
            "control_address": f"{self.local_ip}:{port + 2}",
            "members": [
                {
                    "worker_id": f"rank-{rank}",
                    "session": secrets.token_hex(16),
                    "data_address": f"{address}:{port + rank}",
                    "domain": "peer" if rank and self.args.remote else "local",
                    "architecture": arch,
                }
                for rank, (address, arch) in enumerate(zip(self.addresses, self.arch))
            ],
        }
        path = self.root / "group.json"
        write_json(path, manifest)
        token_file = self.root / "group-token"
        token_file.unlink(missing_ok=True)
        secret(token_file, secrets.token_hex(32))
        self.to_peer(path, token_file)
        files, children, summaries = [], [], []
        with ExitStack() as trial:
            for rank, (root, app, python, peer) in enumerate(
                [
                    (self.root, self.local_script, sys.executable, "local"),
                    (self.other_root, self.other_script, self.other_python, "other"),
                ]
            ):
                record_root = self.output / f"{name}-rank{rank}"
                rank_output = root / name if rank else record_root
                input_path = root / data.name if rank else data
                argv = [
                    python,
                    app / "sync_train.py",
                    input_path,
                    "--output",
                    rank_output,
                    "--manifest",
                    root / path.name,
                    "--rank",
                    rank,
                    "--token-file",
                    root / token_file.name,
                    "--tls",
                    root / "ca.pem",
                    root / f"{peer}.pem",
                    root / f"{peer}.key",
                    "--epochs",
                    self.args.epochs,
                    *extra,
                ]
                out = trial.enter_context(
                    (self.output / f"{name}-rank{rank}.log").open("w+")
                )
                children.append((self.child(argv, out, peer=bool(rank)), out))
                files.append(record_root / "weights.npz")
                summaries.append(record_root / "summary.json")
            wait(children)
        summaries[1].parent.mkdir()
        if self.args.remote:
            command(
                [
                    "scp",
                    *(
                        f"{self.args.remote}:{self.other_root / name / file}"
                        for file in ("weights.npz", "summary.json")
                    ),
                    summaries[1].parent,
                ]
            )
        else:
            import shutil

            for path in (files[1], summaries[1]):
                shutil.copyfile(self.other_root / name / path.name, path)
        return [json.loads(item.read_bytes()) for item in summaries], files

    def native(self, dataset, report):
        runner = self.root / "mesh-ml-worker"
        tokens = {
            name: secrets.token_hex(32) for name in ("operator", "local", "other")
        }
        principals = []
        for name, token in tokens.items():
            principal = {
                "id": name,
                "role": "admin" if name == "operator" else "worker",
                "token_sha256": [hashlib.sha256(token.encode()).hexdigest()],
                "expires_at": int(time.time()) + 3600,
            }
            if name == "operator":
                principal["native_commands"] = [str(runner)]
            else:
                identity = secrets.token_bytes(32)
                path = self.root / f"{name}.identity"
                path.touch(mode=0o600)
                path.write_bytes(identity)
                principal["worker_id"] = hashlib.sha256(identity).hexdigest()
                secret(self.root / f"{name}.token", token)
            principals.append(principal)
        security, execution = (
            self.root / name for name in ("security.json", "execution.json")
        )
        secret(security, json.dumps({"version": 1, "principals": principals}))
        secret(
            execution,
            json.dumps({"native_commands": [str(runner)], "max_task_seconds": 180}),
        )
        self.to_peer(execution, self.root / "other.identity", self.root / "other.token")
        install_runner(
            runner,
            sys.executable,
            APP / "ml_worker.py",
            os.environ.get("PYTHONPATH", ""),
        )
        if self.args.remote:
            require(
                self.remote(["test", "!", "-e", self.root]) == "",
                "remote runner directory exists",
            )
            self.remote(["mkdir", "-m", "700", self.root])
            self.stack.callback(self.remote, ["rm", "-rf", "--", self.root])
            script = launcher(self.other_python, self.other_script / "ml_worker.py", "")
            self.remote(
                ["sh", "-c", 'umask 077; cat > "$1"; chmod 700 "$1"', "sh", runner],
                input=script,
            )
        command([sys.executable, APP / "ml_worker.py", "probe", "torch-cpu"])
        self.remote(
            [
                self.other_python,
                self.other_script / "ml_worker.py",
                "probe",
                "torch-cpu",
            ]
        )
        if self.args.metal:
            command([sys.executable, APP / "ml_worker.py", "probe", self.args.metal])
        with ExitStack() as native:
            log = native.enter_context((self.output / "native.log").open("w+"))
            controller = self.child(
                [
                    self.args.mesh.resolve(),
                    "controller",
                    "start",
                    "--listen",
                    f"{self.local_ip}:0",
                    "--db",
                    self.root / "controller.db",
                    "--artifact-store",
                    self.root / "artifacts",
                    "--tls-cert",
                    self.root / "local.pem",
                    "--tls-key",
                    self.root / "local.key",
                    "--client-ca",
                    self.root / "ca.pem",
                    "--security-policy",
                    security,
                ],
                log,
                stdout=subprocess.PIPE,
            )
            native.callback(stop, controller)
            require(
                select.select([controller.stdout], [], [], 15)[0],
                "controller startup timed out",
            )
            url = controller.stdout.readline().strip()
            require(url.startswith("https://"), "controller failed; inspect native.log")
            workers = []
            for rank, name in enumerate(("local", "other")):
                local = rank == 0
                path = self.root if local else self.other_root
                labels = f"ml,{name}" + (
                    f",{self.args.metal}" if local and self.args.metal else ""
                )
                cmd = [
                    self.args.mesh.resolve() if local else self.other_mesh,
                    "worker",
                    "start",
                    "--controller",
                    url,
                    "--ca",
                    path / "ca.pem",
                    "--identity",
                    path / f"{name}.identity",
                    "--execution-policy",
                    path / execution.name,
                    "--cache-dir",
                    path / "cache",
                    "--max-concurrency",
                    "2",
                    "--labels",
                    labels,
                    "--name",
                    name,
                    "--no-benchmark",
                    "--probe-executables",
                    "mesh-ml-worker",
                ]
                body = (
                    'export MESH_WORKER_TOKEN="$(cat "$1")"\n'
                    'export MESH_TLS_CERT="$2" MESH_TLS_KEY="$3" PATH="$4:$PATH"\n'
                    'echo $$ > "$5"\n'
                    "shift 5\n"
                    'exec "$@"\n'
                )
                argv = [
                    "sh",
                    "-c",
                    body,
                    "mesh-ml",
                    path / f"{name}.token",
                    path / f"{name}.pem",
                    path / f"{name}.key",
                    self.root,
                    path / "worker.pid",
                    *cmd,
                ]
                worker = self.child(argv, log, peer=not local)
                native.callback(stop, worker)
                if not local and self.args.remote:
                    native.callback(
                        self.remote,
                        [
                            "sh",
                            "-c",
                            'if [ -f "$1" ]; then kill "$(cat "$1")" 2>/dev/null || true; fi',
                            "mesh-ml",
                            path / "worker.pid",
                        ],
                    )
                workers.append(worker)
            env = dict(
                os.environ,
                MESH_CA=str(self.root / "ca.pem"),
                MESH_TLS_CERT=str(self.root / "local.pem"),
                MESH_TLS_KEY=str(self.root / "local.key"),
                MESH_OPERATOR_TOKEN=tokens["operator"],
            )
            until = time.monotonic() + 20
            while time.monotonic() < until:
                nodes = json.loads(
                    command([self.args.mesh, "nodes", "--controller", url], env=env)
                )
                if len(nodes) == 2:
                    break
                require(
                    all(proc.poll() is None for proc in workers),
                    "worker failed; inspect native.log",
                )
                time.sleep(0.2)
            else:
                raise TimeoutError("workers did not register; inspect native.log")
            for policy in (
                "static",
                "mesh",
                *([self.args.metal] if self.args.metal else []),
            ):
                destination = self.output / policy
                args = ["--workers", "local", "other"] if policy == "static" else []
                if policy == self.args.metal:
                    args += ["--metal-trial", policy]
                record = self.pipeline(
                    dataset,
                    destination,
                    "static" if policy == "static" else "mesh",
                    ["--controller", url, "--runner", runner, *args],
                    env,
                )
                validate_pipeline(report["independent"]["local"], record)
                report["independent"][policy] = record
                if policy == "static":
                    ledger = (destination / "jobs.json").read_bytes()
                    weights = destination / "trial-00.npz"
                    digest = sha(weights)
                    weights.unlink()
                    resumed = self.pipeline(
                        dataset,
                        destination,
                        "static",
                        ["--controller", url, "--runner", runner, *args],
                        env,
                    )
                    require(
                        sha(weights) == digest
                        and ledger == (destination / "jobs.json").read_bytes()
                        and resumed["test_ensemble"] == record["test_ensemble"],
                        "native resume changed jobs or results",
                    )
                    report["native_resume_verified"] = True
                write_json(self.output / "report.json", report)

    def pipeline(self, dataset, destination, policy, extra=(), env=None):
        return json.loads(
            command(
                [
                    sys.executable,
                    APP / "pipeline.py",
                    "run",
                    dataset,
                    "--output",
                    destination,
                    "--mesh",
                    self.args.mesh,
                    "--policy",
                    policy,
                    "--parallel",
                    self.args.parallel,
                    "--epochs",
                    self.args.hpo_epochs,
                    *extra,
                ],
                env=env,
            )
        )


def validate_pipeline(local, distributed):
    require(
        local["prepared_sha256"] == distributed["prepared_sha256"],
        "prepared data differs across policies",
    )
    by_id = {trial["id"]: trial for trial in distributed["trials"]}
    for trial in local["trials"]:
        other = by_id[trial["id"]]
        require(other["trial"] == trial["trial"], "trial configuration differs")
        require(
            abs(
                other["validation"]["cross_entropy"]
                - trial["validation"]["cross_entropy"]
            )
            < 1e-5,
            "CPU experiment differs from the local training reference",
        )


def launcher(python, worker, pythonpath):
    return f'#!/bin/sh\nexport PYTHONPATH={shlex.quote(pythonpath)}\nexec {shlex.quote(python)} {shlex.quote(str(worker))} "$@"\n'


def install_runner(path, python, worker, pythonpath):
    path.write_text(launcher(python, worker, pythonpath))
    path.chmod(0o700)


def stop(proc):
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=4)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
    if proc.stdout:
        proc.stdout.close()


def wait(children):
    deadline = time.monotonic() + 300
    while True:
        codes = [task.poll() for task, _ in children]
        if all(code == 0 for code in codes):
            return
        if any(code not in (None, 0) for code in codes) or time.monotonic() > deadline:
            for _, log in children:
                log.seek(0)
                print(log.read()[-4000:], file=sys.stderr)
            raise RuntimeError(f"rank processes did not succeed: {codes}")
        time.sleep(0.04)


def host_metadata(run):
    return {
        "uname": run(["uname", "-a"]),
        "arch": run(["uname", "-m"]),
        "cpu": (
            run(["sysctl", "-n", "machdep.cpu.brand_string"])
            if run(["uname", "-s"]) == "Darwin"
            else run(["lscpu"])
        ),
        "rustc": run(
            [
                "sh",
                "-lc",
                'if command -v rustc >/dev/null; then rustc -Vv; else "$HOME/.cargo/bin/rustc" -Vv; fi',
            ]
        ),
        "cargo": run(
            [
                "sh",
                "-lc",
                'if command -v cargo >/dev/null; then cargo -V; else "$HOME/.cargo/bin/cargo" -V; fi',
            ]
        ),
    }


def weight_error(left, right):
    keys = ("w1", "b1", "w2", "b2")
    return max(
        float(np.max(np.abs(a - b)))
        for a, b in zip(shard_data(left, keys), shard_data(right, keys))
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--mesh", type=Path, default=REPO / "target/debug/mesh")
    parser.add_argument("--remote")
    parser.add_argument("--remote-repo")
    parser.add_argument("--remote-mesh")
    parser.add_argument("--remote-python")
    parser.add_argument("--local-ip", default="127.0.0.1")
    parser.add_argument("--remote-ip", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=34761)
    parser.add_argument("--epochs", type=int, default=12)
    parser.add_argument("--hpo-epochs", type=int, default=20)
    parser.add_argument("--parallel", type=int, default=4)
    parser.add_argument("--metal", choices=("mlx", "torch-mps"))
    parser.add_argument("--conditions", required=True)
    parser.add_argument("--only", choices=("native", "sync", "all"), default="all")
    parser.add_argument("--dataset", type=Path)
    args = parser.parse_args()
    require(
        not args.remote
        or all((args.remote_repo, args.remote_mesh, args.remote_python)),
        "provide all three remote paths",
    )
    require(1024 <= args.port <= 65533, "invalid port range")
    args.output.mkdir(parents=True, exist_ok=False)
    with ExitStack() as stack:
        root = Path(
            stack.enter_context(
                tempfile.TemporaryDirectory(prefix="mesh-ml-lab-", dir="/tmp")
            )
        )
        lab = Lab(args, root, stack)
        report = {"environment": lab.environment(), "independent": {}}
        certificates(root, lab.local_ip)
        lab.to_peer(*(root / file for file in ("ca.pem", "other.pem", "other.key")))
        dataset = args.dataset or lab.output / "dataset"
        if not args.dataset:
            fetch(dataset)
        report["independent"]["local"] = lab.pipeline(
            dataset, lab.output / "local", "local"
        )
        write_json(lab.output / "report.json", report)
        if args.only != "native":
            lab.sync(lab.output / "local" / "prepared.npz", report)
        if args.only != "sync":
            lab.native(dataset, report)
        write_json(lab.output / "report.json", report)
    print(lab.output / "report.json")


if __name__ == "__main__":
    main()
