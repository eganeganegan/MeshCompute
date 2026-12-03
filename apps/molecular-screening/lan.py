#!/usr/bin/env python3
"""Provision an isolated mTLS LAN cluster for screening validation and benchmarks."""

import argparse
import ipaddress
import json
import os
import secrets
import select
import shlex
import shutil
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from pathlib import Path

import benchmark
from screen import Mesh, run
from screen_worker import atomic_bytes, digest_bytes, encoded, require

HERE = Path(__file__).resolve().parent
REMOTE = r"""
import json, os, pathlib, shutil, subprocess, sys
root = pathlib.Path(sys.argv[1])
config = json.loads((root / 'remote.json').read_text())
children = []
try:
    (root/'bin').mkdir()
    runner = root/'bin'/'mesh-screen-worker'
    shutil.copyfile(config['script'], runner)
    runner.chmod(0o755)
    (root/'bin'/'vina').symlink_to(config['vina'])
    cpus = sorted(os.sched_getaffinity(0))
    slots = config['slots']
    if len(cpus) < 2 * slots:
        raise RuntimeError('Linux host needs distinct CPUs for both workers')
    for index, worker in enumerate(config['workers']):
        env = dict(os.environ, PATH=str(root/'bin')+os.pathsep+os.environ['PATH'],
            MESH_CONTROLLER=config['controller'], MESH_CA=str(root/'ca.pem'),
            MESH_TLS_CERT=str(root/'client.pem'), MESH_TLS_KEY=str(root/'client.key'),
            MESH_WORKER_TOKEN=worker['token'])
        affinity = ','.join(map(str, cpus[index*slots:(index+1)*slots]))
        with (root/(worker['name']+'.log')).open('w') as log:
            process = subprocess.Popen(['taskset','-c',affinity,config['mesh'],'worker','start',
                '--identity',str(root/(worker['name']+'.identity')),'--execution-policy',str(root/'execution.json'),
                '--name',worker['name'],'--labels',worker['labels'],'--no-benchmark',
                '--probe-executables','mesh-screen-worker,vina',
                '--cpu-slots',str(slots),'--max-concurrency',str(slots),
                '--cache-dir',str(root/(worker['name']+'-cache')),'--cache-capacity','128M'],
                stdin=subprocess.DEVNULL,stdout=log,stderr=log,env=env,cwd=root)
        children.append(process)
    print('READY', flush=True)
    sys.stdin.read()
finally:
    for child in children:
        child.terminate()
    for child in children:
        try:
            child.wait(timeout=8)
        except subprocess.TimeoutExpired:
            child.kill()
            child.wait()
"""


def checked(argv, **options):
    return subprocess.check_output(
        list(map(str, argv)), text=True, timeout=90, **options
    ).strip()


def ssh(host, *argv):
    return checked(["ssh", "-o", "BatchMode=yes", host, shlex.join(map(str, argv))])


def stop(process):
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=8)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


def disconnect(process):
    if process.poll() is None:
        process.stdin.close()
        try:
            process.wait(timeout=20)
        except subprocess.TimeoutExpired:
            stop(process)


def first_line(process, description):
    if not select.select([process.stdout], [], [], 20)[0]:
        raise RuntimeError(f"{description} timed out")
    line = process.stdout.readline().strip()
    if not line:
        raise RuntimeError(f"{description} exited early")
    return line


def credentials(root, address):
    conf = root / "ca.cnf"
    conf.write_text(
        "[req]\nprompt=no\ndistinguished_name=dn\nx509_extensions=ca\n"
        "[dn]\nCN=Mesh screening benchmark CA\n"
        "[ca]\nbasicConstraints=critical,CA:TRUE\nkeyUsage=critical,keyCertSign,cRLSign\n"
    )

    def openssl(*params):
        subprocess.run(
            ["openssl", *params],
            cwd=root,
            capture_output=True,
            timeout=20,
            check=True,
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
        conf.name,
    )
    extension = root / "extensions.cnf"
    for name, usage in (("server", "serverAuth"), ("client", "clientAuth")):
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
            f"/CN=mesh-screening-{name}",
        )
        extension.write_text(
            "basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\n"
            f"extendedKeyUsage={usage}\n"
            + (f"subjectAltName=IP:{address}\n" if name == "server" else "")
        )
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
            extension.name,
        )


def policies(root, runner):
    entries = []
    tokens = {}
    for name in ("admin", "mac", "linux-a", "linux-b"):
        token = secrets.token_hex(32)
        tokens[name] = token
        entry = {
            "id": name,
            "role": "admin" if name == "admin" else "worker",
            "token_sha256": [digest_bytes(token.encode())[7:]],
            "expires_at": int(time.time()) + 14400,
        }
        if name == "admin":
            entry["native_commands"] = [str(runner)]
        else:
            identity = secrets.token_bytes(32)
            atomic_bytes(root / f"{name}.identity", identity)
            entry["worker_id"] = digest_bytes(identity)[7:]
        entries.append(entry)
    atomic_bytes(root / "security.json", encoded({"version": 1, "principals": entries}))
    atomic_bytes(
        root / "execution.json",
        encoded({"native_commands": [str(runner)], "max_task_seconds": 900}),
    )
    return tokens


def collect_workers(executable, controller, names):
    mesh = Mesh(executable, controller)
    deadline = time.monotonic() + 40
    while time.monotonic() < deadline:
        ready = {node["name"]: node for node in mesh.nodes() if node["online"]}
        if names <= ready.keys():
            for name in names:
                executables = ready[name]["capabilities"]["capacity"]["executables"]
                require(
                    {"vina", "mesh-screen-worker"}.issubset(executables),
                    f"{name} lacks a probed executable",
                )
            return ready
        time.sleep(0.20)
    raise RuntimeError("screening workers did not register")


@contextmanager
def cluster(args):
    address = str(ipaddress.IPv4Address(args.advertise))
    require(1 <= args.slots <= 8, "slots must be between 1 and 8")
    revision = checked(["git", "rev-parse", "HEAD"])
    require(
        revision
        == ssh(args.remote, "git", "-C", args.remote_repo, "rev-parse", "HEAD"),
        "push and fast-forward the same screening revision on both hosts",
    )
    require(
        not checked(["git", "status", "--porcelain"])
        and not ssh(
            args.remote, "git", "-C", args.remote_repo, "status", "--porcelain"
        ),
        "screening benchmark requires clean source checkouts",
    )
    root = Path("/tmp") / f"mesh-screen-lan-{secrets.token_hex(8)}"
    runner = root / "bin" / "mesh-screen-worker"
    with ExitStack() as stack:
        root.mkdir(mode=0o700)
        stack.callback(shutil.rmtree, root)
        runner.parent.mkdir()
        shutil.copyfile(HERE / "screen_worker.py", runner)
        runner.chmod(0o755)
        (root / "bin" / "vina").symlink_to(args.vina.resolve(strict=True))
        credentials(root, address)
        tokens = policies(root, runner)
        args.logs.mkdir(parents=True, exist_ok=False)
        log = stack.enter_context((args.logs / "local.log").open("w"))
        controller = subprocess.Popen(
            [
                args.mesh,
                "controller",
                "start",
                "--listen",
                "0.0.0.0:0",
                "--lease-secs",
                "15",
                "--tls-cert",
                "server.pem",
                "--tls-key",
                "server.key",
                "--client-ca",
                "ca.pem",
                "--security-policy",
                "security.json",
            ],
            cwd=root,
            stdout=subprocess.PIPE,
            stderr=log,
            text=True,
        )
        stack.callback(stop, controller)
        listen = first_line(controller, "controller")
        require(listen.startswith("https://"), f"unexpected listener {listen}")
        url = f"https://{address}:{listen.rsplit(':', 1)[1]}"
        env = {
            "MESH_CONTROLLER": url,
            "MESH_CA": str(root / "ca.pem"),
            "MESH_TLS_CERT": str(root / "client.pem"),
            "MESH_TLS_KEY": str(root / "client.key"),
            "MESH_OPERATOR_TOKEN": tokens["admin"],
            "PATH": str(root / "bin") + os.pathsep + os.environ["PATH"],
        }
        old = {key: os.environ.get(key) for key in env}

        def restore_env():
            for key, value in old.items():
                if value is None:
                    os.environ.pop(key, None)
                else:
                    os.environ[key] = value

        os.environ.update(env)
        stack.callback(restore_env)
        worker = subprocess.Popen(
            [
                args.mesh,
                "worker",
                "start",
                "--identity",
                "mac.identity",
                "--execution-policy",
                "execution.json",
                "--name",
                "mac",
                "--labels",
                "mac,screen-hetero",
                "--no-benchmark",
                "--probe-executables",
                "mesh-screen-worker,vina",
                "--cpu-slots",
                str(args.slots),
                "--max-concurrency",
                str(args.slots),
                "--cache-dir",
                "mac-cache",
                "--cache-capacity",
                "128M",
            ],
            cwd=root,
            env={**os.environ, "MESH_WORKER_TOKEN": tokens["mac"]},
            stdout=log,
            stderr=log,
        )
        stack.callback(stop, worker)
        ssh(args.remote, "mkdir", "-m", "700", root)

        def cleanup_remote():
            try:
                subprocess.run(
                    ["scp", f"{args.remote}:{root}/linux-*.log", str(args.logs)],
                    capture_output=True,
                    timeout=20,
                    check=False,
                )
            finally:
                ssh(args.remote, "rm", "-rf", "--", root)

        stack.callback(cleanup_remote)
        remote_config = {
            "mesh": args.remote_mesh,
            "vina": args.remote_vina,
            "controller": url,
            "script": f"{args.remote_repo}/apps/molecular-screening/screen_worker.py",
            "slots": args.slots,
            "workers": [
                {
                    "name": "linux-a",
                    "labels": "linux-a,screen-hetero,screen-homogeneous",
                    "token": tokens["linux-a"],
                },
                {
                    "name": "linux-b",
                    "labels": "linux-b,screen-homogeneous",
                    "token": tokens["linux-b"],
                },
            ],
        }
        atomic_bytes(root / "remote.json", encoded(remote_config))
        remote_files = [
            "ca.pem",
            "client.pem",
            "client.key",
            "linux-a.identity",
            "linux-b.identity",
            "remote.json",
            "execution.json",
        ]
        checked(
            ["scp", *[root / name for name in remote_files], f"{args.remote}:{root}/"]
        )
        ssh(args.remote, "chmod", "600", *[root / name for name in remote_files])
        remote = subprocess.Popen(
            [
                "ssh",
                "-o",
                "BatchMode=yes",
                args.remote,
                shlex.join(["python3", "-u", "-c", REMOTE, str(root)]),
            ],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=log,
            text=True,
        )
        stack.callback(disconnect, remote)
        require(
            first_line(remote, "Linux worker bootstrap") == "READY",
            "Linux workers failed to launch",
        )
        nodes = collect_workers(args.mesh, url, {"mac", "linux-a", "linux-b"})
        yield url, str(runner), nodes


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("dataset", type=Path)
    parser.add_argument("--redock", type=Path, required=True)
    parser.add_argument("--reference", type=Path, required=True)
    parser.add_argument("--mesh", type=Path, required=True)
    parser.add_argument("--vina", type=Path, required=True)
    parser.add_argument("--remote", required=True)
    parser.add_argument("--remote-repo", required=True)
    parser.add_argument("--remote-mesh", required=True)
    parser.add_argument("--remote-vina", required=True)
    parser.add_argument("--advertise", required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--logs", type=Path, required=True)
    parser.add_argument("--slots", type=int, default=2)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--target-seconds", type=float, default=8)
    args = parser.parse_args()
    args.mesh = str(args.mesh.resolve(strict=True))
    args.logs = args.logs.absolute()
    require(not args.output.exists(), "choose a fresh benchmark output directory")
    with cluster(args) as (url, runner, nodes):
        controls = {}
        from public_data import redock

        def control(item):
            name, pool = item
            from screen import run_arguments

            command = argparse.ArgumentParser()
            run_arguments(command)
            directory = args.logs / f"redock-{name}"
            options = command.parse_args(
                [
                    str(args.redock),
                    "--run-dir",
                    str(directory),
                    "--mesh",
                    args.mesh,
                    "--controller",
                    url,
                    "--runner",
                    runner,
                    "--workers",
                    name,
                    "--pool",
                    pool,
                    "--policy",
                    "static",
                    "--attempts",
                    "1",
                ]
            )
            result = run(options)
            require(
                result["states"] == {"succeeded": 1},
                f"redocking did not complete on {name}",
            )
            validation = redock(
                args.reference, directory / "poses" / "imatinib.pdbqt", 2.0
            )
            require(validation["passed"], f"redocking failed at {name}: {validation}")
            print(name, validation, flush=True)
            return name, validation

        with ThreadPoolExecutor(max_workers=3) as executor:
            controls.update(
                executor.map(
                    control,
                    (
                        ("mac", "screen-hetero"),
                        ("linux-a", "screen-hetero"),
                        ("linux-b", "screen-homogeneous"),
                    ),
                )
            )
        atomic_bytes(args.logs / "redock.json", encoded(controls))
        parameters = benchmark.parser().parse_args(
            [
                str(args.dataset),
                "--output",
                str(args.output),
                "--runner",
                runner,
                "--mesh",
                args.mesh,
                "--controller",
                url,
                "--repeats",
                str(args.repeats),
                "--target-seconds",
                str(args.target_seconds),
                "--case",
                "single:static:screen-hetero:mac",
                "--case",
                "homogeneous:static:screen-homogeneous",
                "--case",
                "heterogeneous-static:static:screen-hetero",
                "--case",
                "heterogeneous-adaptive:adaptive:screen-hetero",
                "--case",
                "heterogeneous-locality:locality:screen-hetero",
            ]
        )
        report = benchmark.run(parameters)
        report["redock"] = controls
        report["environment"] = {
            "transport": "mTLS over LAN",
            "homogeneous_topology": "two CPU-pinned daemons on one Linux host",
            "mac_uname": checked(["uname", "-a"]),
            "linux_uname": ssh(args.remote, "uname", "-a"),
            "mac_cpu": checked(["sysctl", "-n", "machdep.cpu.brand_string"]),
            "linux_cpu": ssh(args.remote, "lscpu"),
            "worker_ids": {name: n["id"] for name, n in nodes.items()},
            "mac_power": checked(["pmset", "-g", "batt"]),
            "worker_parallel_jobs": args.slots,
        }
        atomic_bytes(args.output / "measurements.json", encoded(report))
        print(json.dumps(report["median_ligands_per_second"], indent=2))


if __name__ == "__main__":
    main()
