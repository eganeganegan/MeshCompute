#!/usr/bin/env python3
"""Validate native GROMACS and benchmark an isolated loopback or two-host Mesh pool."""

import argparse
import hashlib
import ipaddress
import json
import math
import os
import secrets
import select
import shlex
import shutil
import subprocess
import sys
import tempfile
import time
from contextlib import ExitStack, contextmanager
from pathlib import Path

from ensemble import Mesh, arguments, run
from md_worker import atomic, call, effective_mdp, json_bytes, probe, unpack

HERE = Path(__file__).resolve().parent
REMOTE_WORKER = """
import json, os, pathlib, shutil, subprocess, sys
root = pathlib.Path(sys.argv[1])
args = json.loads((root/'remote.json').read_text())
shutil.copyfile(args['script'], root/'mesh-md-worker')
(root/'mesh-md-worker').chmod(0o755)
env = dict(os.environ, **args['env'])
env['PATH'] = str(root)+os.pathsep+args['gmx_dir']+os.pathsep+os.environ['PATH']
with (root/'worker.log').open('w') as log:
    child = subprocess.Popen(args['command'], cwd=root, env=env, stdout=log, stderr=log)
    try:
        print('READY', flush=True)
        sys.stdin.read()
    finally:
        child.terminate()
        try:
            child.wait(timeout=8)
        except subprocess.TimeoutExpired:
            child.kill()
            child.wait()
"""


def checked(*args, **options):
    return subprocess.check_output(
        list(map(str, args)), text=True, timeout=60, **options
    ).strip()


def ssh(host, *command):
    return checked(
        "ssh",
        "-o",
        "BatchMode=yes",
        "-o",
        "ConnectTimeout=8",
        host,
        shlex.join(map(str, command)),
    )


def stop(child, graceful_pipe=False):
    if child.poll() is None:
        if graceful_pipe:
            child.stdin.close()
        else:
            child.terminate()
        try:
            child.wait(timeout=12)
        except subprocess.TimeoutExpired:
            child.kill()
            child.wait()


def first_line(child):
    if select.select([child.stdout], [], [], 15)[0]:
        line = child.stdout.readline().strip()
        if line:
            return line
    raise RuntimeError("cluster process failed during startup")


def credentials(root, address, runner):
    def openssl(*args):
        subprocess.run(
            ["openssl", *args], cwd=root, capture_output=True, check=True, timeout=20
        )

    (root / "ca.cnf").write_text(
        "[req]\nprompt=no\ndistinguished_name=dn\nx509_extensions=ca\n[dn]\nCN=Mesh MD test\n"
        "[ca]\nbasicConstraints=critical,CA:TRUE\nkeyUsage=critical,keyCertSign,cRLSign\n"
    )
    openssl(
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
        "ca.cnf",
    )
    for name in ("server", "client"):
        openssl(
            "req",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-keyout",
            f"{name}.key",
            "-out",
            f"{name}.csr",
            "-subj",
            f"/CN=mesh-md-{name}",
        )
        ext = "basicConstraints=critical,CA:FALSE\n"
        ext += (
            f"extendedKeyUsage=serverAuth\nsubjectAltName=IP:{address}\n"
            if name == "server"
            else "extendedKeyUsage=clientAuth\n"
        )
        (root / "ext.cnf").write_text(ext)
        openssl(
            "x509",
            "-req",
            "-in",
            f"{name}.csr",
            "-CA",
            "ca.pem",
            "-CAkey",
            "ca.key",
            "-CAcreateserial",
            "-out",
            f"{name}.pem",
            "-days",
            "1",
            "-extfile",
            "ext.cnf",
        )
    entries = []
    tokens = {}
    for name in ("admin", "local", "remote"):
        token = secrets.token_hex(32)
        tokens[name] = token
        entry = {
            "id": name,
            "role": "admin" if name == "admin" else "worker",
            "token_sha256": [hashlib.sha256(token.encode()).hexdigest()],
            "expires_at": int(time.time()) + 7200,
        }
        if name == "admin":
            entry["native_commands"] = [str(runner)]
        else:
            key = secrets.token_bytes(32)
            atomic(root / f"{name}.identity", key)
            entry["worker_id"] = hashlib.sha256(key).hexdigest()
        entries.append(entry)
    atomic(root / "policy.json", json_bytes({"version": 1, "principals": entries}))
    atomic(
        root / "execution.json",
        json_bytes({"native_commands": [str(runner)], "max_task_seconds": 1200}),
    )
    return tokens


def worker_args(name, labels):
    return [
        "worker",
        "start",
        "--name",
        name,
        "--labels",
        labels,
        "--identity",
        f"{name}.identity",
        "--cpu-slots",
        "2",
        "--max-concurrency",
        "2",
        "--probe-executables",
        "mesh-md-worker,gmx",
        "--cache-dir",
        f"{name}-cache",
        "--cache-capacity",
        "512M",
        "--drain-grace-secs",
        "0",
        "--no-benchmark",
    ]


@contextmanager
def cluster(args):
    old = os.environ.copy()
    with ExitStack() as stack:
        root = Path(
            stack.enter_context(
                tempfile.TemporaryDirectory(prefix="mesh-md-lab-", dir="/tmp")
            )
        )
        runner = root / "mesh-md-worker"
        shutil.copyfile(HERE / "md_worker.py", runner)
        runner.chmod(0o755)
        output = args.output
        log = stack.enter_context((output / "cluster.log").open("w"))
        address = "127.0.0.1"
        config = ["--listen", "127.0.0.1:0", "--lease-secs", "5"]
        link = {}
        if args.remote:
            address = str(ipaddress.IPv4Address(args.advertise))
            require_revision(args)
            tokens = credentials(root, address, runner)
            config = [
                "--listen",
                "0.0.0.0:0",
                "--lease-secs",
                "8",
                "--tls-cert",
                "server.pem",
                "--tls-key",
                "server.key",
                "--client-ca",
                "ca.pem",
                "--security-policy",
                "policy.json",
            ]
            link = {
                "MESH_CA": str(root / "ca.pem"),
                "MESH_TLS_CERT": str(root / "client.pem"),
                "MESH_TLS_KEY": str(root / "client.key"),
            }
        else:
            tokens = {"admin": secrets.token_hex(32), "local": secrets.token_hex(32)}
        for key in ("MESH_CA", "MESH_TLS_CERT", "MESH_TLS_KEY"):
            os.environ.pop(key, None)
        os.environ.update(
            link, MESH_OPERATOR_TOKEN=tokens["admin"], MESH_WORKER_TOKEN=tokens["local"]
        )
        stack.callback(lambda: (os.environ.clear(), os.environ.update(old)))
        server = subprocess.Popen(
            [args.mesh, "controller", "start", *config],
            cwd=root,
            stdout=subprocess.PIPE,
            stderr=log,
            text=True,
        )
        stack.callback(stop, server)
        listen = first_line(server)
        url = f"{'https' if args.remote else 'http'}://{address}:{listen.rsplit(':', 1)[1]}"
        os.environ["MESH_CONTROLLER"] = url
        path = str(root) + os.pathsep + old["PATH"]

        def launch(name, labels):
            invocation = worker_args(name, labels)
            if args.remote:
                invocation += ["--execution-policy", "execution.json"]
            child = subprocess.Popen(
                [args.mesh, *invocation],
                cwd=root,
                stdout=log,
                stderr=log,
                env={**os.environ, "PATH": path},
            )
            stack.callback(stop, child)
            return child

        workers = {"local": launch("local", "md,local")}
        names = {"local"}
        if args.remote:
            names.add("remote")
            ssh(args.remote, "mkdir", "-m", "700", root)

            def cleanup():
                subprocess.run(
                    [
                        "scp",
                        f"{args.remote}:{root}/worker.log",
                        str(output / "remote.log"),
                    ],
                    capture_output=True,
                    timeout=15,
                    check=False,
                )
                ssh(args.remote, "rm", "-rf", "--", root)

            stack.callback(cleanup)
            data = {
                "command": [
                    args.remote_mesh,
                    *worker_args("remote", "md,remote"),
                    "--execution-policy",
                    "execution.json",
                ],
                "env": {
                    **link,
                    "MESH_CONTROLLER": url,
                    "MESH_WORKER_TOKEN": tokens["remote"],
                },
                "script": f"{args.remote_repo}/apps/md-ensemble/md_worker.py",
                "gmx_dir": args.remote_gmx_dir,
            }
            atomic(root / "remote.json", json_bytes(data))
            files = [
                "ca.pem",
                "client.pem",
                "client.key",
                "remote.identity",
                "remote.json",
                "execution.json",
            ]
            checked("scp", *[root / file for file in files], f"{args.remote}:{root}/")
            child = subprocess.Popen(
                [
                    "ssh",
                    "-o",
                    "BatchMode=yes",
                    args.remote,
                    shlex.join(["python3", "-u", "-c", REMOTE_WORKER, str(root)]),
                ],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=log,
                text=True,
            )
            stack.callback(stop, child, True)
            if first_line(child) != "READY":
                raise RuntimeError("remote worker failed to launch")
        elif args.mode == "recovery":
            names.add("replacement")
            workers["replacement"] = launch("replacement", "md,replacement")
        mesh = Mesh(args.mesh, url)
        until(lambda: names <= {n["name"] for n in mesh.run("nodes") if n["online"]})
        yield mesh, runner, workers


def require_revision(args):
    local = checked("git", "rev-parse", "HEAD")
    remote = ssh(args.remote, "git", "-C", args.remote_repo, "rev-parse", "HEAD")
    if (
        local != remote
        or checked("git", "status", "--porcelain")
        or ssh(args.remote, "git", "-C", args.remote_repo, "status", "--porcelain")
    ):
        raise ValueError("validate committed, matching revisions on both hosts")


def until(test, timeout=60):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = test()
        if value:
            return value
        time.sleep(0.15)
    raise RuntimeError("condition did not reach readiness before deadline")


def run_options(args, mesh, runner, plan_name, pool, *, run_name=None):
    parser = argparse.ArgumentParser()
    arguments(parser)
    system = "alchemical" if plan_name == "windows" else "system"
    return parser.parse_args(
        [
            str(args.fixture / system),
            str(args.fixture / f"{plan_name}.json"),
            "--run-dir",
            str(args.output / (run_name or plan_name)),
            "--mesh",
            args.mesh,
            "--controller",
            mesh.url,
            "--runner",
            str(runner),
            "--pool",
            pool,
            "--checkpoint-ms",
            "100",
            "--deadline",
            "480",
        ]
    )


def validate_reference(args, mesh, runner):
    options = run_options(args, mesh, runner, "reference", args.reference_pool)
    summary = run(options)
    if summary["committed_trajectories"] != 1:
        raise RuntimeError(f"distributed reference failed: {summary}")
    analysis = json.loads(
        next((options.run_dir / "analysis").glob("*.json")).read_bytes()
    )
    spec = analysis["simulation"]["spec"]
    work = args.output / "reference-native"
    work.mkdir()
    archive = work / "released.tar"
    mesh.get(analysis["trajectory_sha256"], archive)
    collected = work / "collected"
    collected.mkdir()
    unpack(archive, collected)
    gmx = probe()["command"]
    (work / "reference.mdp").write_text(
        effective_mdp(options.system / "base.mdp", spec)
    )
    env = {**os.environ, "GMXLIB": str(options.system)}
    call(
        [
            gmx,
            "grompp",
            "-f",
            "reference.mdp",
            "-c",
            options.system / "start.gro",
            "-p",
            options.system / "topol.top",
            "-o",
            "direct.tpr",
        ],
        cwd=work,
        env=env,
    )
    call(
        [
            gmx,
            "mdrun",
            "-s",
            "direct.tpr",
            "-deffnm",
            "direct",
            "-ntmpi",
            "1",
            "-ntomp",
            "1",
            "-pin",
            "off",
            "-nb",
            "cpu",
            "-pme",
            "cpu",
            "-reprod",
        ],
        cwd=work,
        env=env,
    )

    def gro(path):
        lines = path.read_text().splitlines()
        return [[float(line[i : i + 8]) for i in (20, 28, 36)] for line in lines[2:-1]]

    a, b = gro(collected / "final.gro"), gro(work / "direct.gro")
    if len(a) != len(b):
        raise RuntimeError("reference atom count differs")
    displacement = math.sqrt(
        sum(sum((x - y) ** 2 for x, y in zip(a, b)) for a, b in zip(a, b)) / len(a)
    )
    ndx = work / "dihedrals.ndx"
    ndx.write_text(
        "[ features ]\n"
        + "\n".join(" ".join(map(str, feature)) for feature in spec["features"])
        + "\n"
    )
    call(
        [
            gmx,
            "angle",
            "-f",
            "direct.xtc",
            "-n",
            ndx,
            "-type",
            "dihedral",
            "-all",
            "-ov",
            "features.xvg",
        ],
        cwd=work,
        stdin="0\n",
    )
    direct = [
        [float(v) for v in line.split()]
        for line in (work / "features.xvg").read_text().splitlines()
        if line.strip() and not line.startswith(("#", "@"))
    ]
    if len(direct) != len(analysis["frames"]):
        raise RuntimeError("reference and distributed frame counts differ")
    max_angle = max(
        abs(((v - w + 180) % 360) - 180)
        for local, remote in zip(direct, analysis["frames"])
        for v, w in zip(local[2:], remote[1:])
    )
    if displacement > 0.01 or max_angle > 2:
        raise RuntimeError(
            f"native reference disagreement: {displacement} nm and {max_angle} degrees"
        )
    return {
        "frames": len(direct),
        "atom_count": len(a),
        "final_rmsd_nm": displacement,
        "max_periodic_feature_error_deg": max_angle,
    }


def validate_recovery(args, mesh, runner, workers):
    options = run_options(args, mesh, runner, "recovery", "md")
    arguments = [
        sys.executable,
        str(HERE / "ensemble.py"),
        "run",
        str(options.system),
        str(options.plan),
        "--run-dir",
        str(options.run_dir),
        "--mesh",
        args.mesh,
        "--controller",
        mesh.url,
        "--runner",
        str(runner),
        "--pool",
        "md",
        "--checkpoint-ms",
        "100",
        "--deadline",
        "480",
    ]
    with (args.output / "driver.log").open("w") as log:
        child = subprocess.Popen(arguments, stdout=log, stderr=log)
        try:
            state_path = options.run_dir / "state.json"

            def publication():
                if child.poll() is not None:
                    raise RuntimeError("driver terminated before fault injection")
                if state_path.exists():
                    state = json.loads(state_path.read_bytes())
                    for row in state["replicas"].values():
                        if row.get("active") and row["stage"] == "simulate":
                            job = mesh.run("inspect", row["active"]["job"])
                            if (
                                job.get("latest_checkpoint")
                                and job["state"] == "running"
                            ):
                                return job
                return None

            job = until(publication)
            name = next(
                n["name"] for n in mesh.run("nodes") if n["id"] == job["worker_id"]
            )
            interrupted = time.monotonic()
            stop(workers[name])

            def resumed():
                row = mesh.run("inspect", job["id"])
                return (
                    row
                    if row["attempt"] >= 2 and row["state"] in {"running", "succeeded"}
                    else None
                )

            until(resumed)
            retry_seconds = time.monotonic() - interrupted
            if child.wait(timeout=200):
                raise RuntimeError("interrupted driver workload failed; see driver.log")
            analysis = json.loads(
                next((options.run_dir / "analysis").glob("*.json")).read_bytes()
            )
            result = analysis["simulation"]
            state = json.loads(state_path.read_bytes())
            row = next(iter(state["replicas"].values()))
            if not (
                result["resumed_step"] > 0
                and row["simulate"]["attempt"] > 1
                and row["simulate"]["worker"] != job["worker_id"]
                and result["completed_steps"] == 30000
            ):
                raise RuntimeError("checkpoint recovery did not resume on replacement")
            return {
                "retry_detected_seconds": retry_seconds,
                "time_to_collected_result_seconds": time.monotonic() - interrupted,
                "resumed_step": result["resumed_step"],
                "completed_steps": result["completed_steps"],
                "trajectory_frames": len(analysis["frames"]),
                "checkpoint": result["resumed_sha256"],
                "first_published_checkpoint": job["latest_checkpoint"]["artifact"][
                    "digest"
                ],
            }
        finally:
            stop(child)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=["pilot", "reference", "recovery"])
    parser.add_argument("fixture", type=Path)
    parser.add_argument("--mesh", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--remote")
    parser.add_argument("--remote-mesh")
    parser.add_argument("--remote-repo")
    parser.add_argument("--remote-gmx-dir")
    parser.add_argument("--advertise")
    parser.add_argument("--reference-pool", default="local")
    parser.add_argument("--repeats", type=int, default=1)
    args = parser.parse_args()
    args.mesh = str(args.mesh.resolve(strict=True))
    args.fixture = args.fixture.resolve(strict=True)
    args.output = args.output.absolute()
    args.output.mkdir(parents=True, exist_ok=False)
    with cluster(args) as (mesh, runner, workers):
        if args.mode == "reference":
            report = validate_reference(args, mesh, runner)
        elif args.mode == "recovery":
            report = validate_recovery(args, mesh, runner, workers)
        else:
            cases = [
                ("single", "fixed", "local"),
                ("fixed", "fixed", "md"),
                ("adaptive", "adaptive", "md"),
            ]
            report = {"trials": [], "workers": mesh.run("nodes")}
            for trial in range(args.repeats):
                offset = trial % len(cases)
                for case, plan_name, pool in cases[offset:] + cases[:offset]:
                    summary = run(
                        run_options(
                            args,
                            mesh,
                            runner,
                            plan_name,
                            pool,
                            run_name=f"{trial + 1}-{case}",
                        )
                    )
                    if summary["committed_trajectories"] != 12:
                        raise RuntimeError(f"pilot case failed: {case}, {summary}")
                    report["trials"].append(
                        {"case": case, "trial": trial + 1, "summary": summary}
                    )
                    atomic(args.output / "report.json", json_bytes(report))
                    print(
                        case,
                        trial + 1,
                        round(summary["aggregate_ns_per_day"], 1),
                        flush=True,
                    )
            for case, count in (("sweep", 4), ("windows", 3)):
                summary = run(run_options(args, mesh, runner, case, "md"))
                if summary["committed_trajectories"] != count:
                    raise RuntimeError(f"{case} failed: {summary}")
                report[case] = summary
        report["revision"] = checked("git", "rev-parse", "HEAD")
        atomic(args.output / "report.json", json_bytes(report))
        if args.mode != "pilot":
            print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
