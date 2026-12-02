#!/usr/bin/env python3
"""Verify managed runtime admission with workers on macOS and Linux over a LAN."""

import argparse
import hashlib
import ipaddress
import json
import os
from pathlib import Path
import platform
import re
import secrets
import select
import shlex
import subprocess
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
REMOTE = r"""
import json, os, pathlib, select, subprocess, sys
root, binary = pathlib.Path(sys.argv[1]), sys.argv[2]
config = json.loads((root/'remote.json').read_text())
children = []
with (root/'process.log').open('w') as log:
    try:
        controller = subprocess.Popen([binary, 'controller', 'start', '--listen', '0.0.0.0:0', '--lease-secs', '4', '--tls-cert', 'server.pem', '--tls-key', 'server.key', '--client-ca', 'ca.pem', '--security-policy', 'security.json'], cwd=root, stdout=subprocess.PIPE, stderr=log, text=True)
        children.append(controller)
        line = controller.stdout.readline().strip()
        if not line.startswith('https://'): raise RuntimeError('controller failed: '+(root/'process.log').read_text())
        port = line.rsplit(':',1)[1]
        env = dict(os.environ, MESH_WORKER_TOKEN=config['token'], MESH_TLS_CERT=str(root/'mint.pem'), MESH_TLS_KEY=str(root/'mint.key'))
        worker = subprocess.Popen([binary, 'worker', 'start', '--controller', 'https://localhost:'+port, '--ca', str(root/'ca.pem'), '--identity', str(root/'mint.identity'), '--execution-policy', str(root/'execution.json'), '--no-benchmark', '--name', 'mint-lan-test'], cwd=root, env=env, stdout=log, stderr=log)
        children.append(worker)
        print(port, flush=True)
        if select.select([sys.stdin], [], [], 120)[0]: sys.stdin.readline()
    finally:
        for child in reversed(children):
            if child.poll() is None: child.terminate()
            try: child.wait(timeout=5)
            except subprocess.TimeoutExpired: child.kill(); child.wait()
"""


def command(argv, **kwargs):
    try:
        return (
            subprocess.check_output(
                [str(x) for x in argv],
                cwd=ROOT,
                stderr=subprocess.PIPE,
                timeout=60,
                **kwargs,
            )
            .decode()
            .strip()
        )
    except subprocess.CalledProcessError as error:
        raise RuntimeError(error.stderr.decode(errors="replace")) from error


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--remote", required=True)
    parser.add_argument("--remote-repo", required=True)
    parser.add_argument(
        "--hostname",
        required=True,
        help="Resolvable controller DNS name or IPv4 address; SSH aliases are not DNS",
    )
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9.-]*", args.hostname):
        parser.error("hostname must be a DNS name covered by the test certificate")

    def ssh(argv):
        return command(["ssh", "-o", "BatchMode=yes", args.remote, shlex.join(argv)])

    revision = command(["git", "rev-parse", "HEAD"])
    if revision != ssh(["git", "-C", args.remote_repo, "rev-parse", "HEAD"]):
        raise RuntimeError(
            "push and fast-forward the same revision on both hosts first"
        )
    if command(["git", "status", "--porcelain"]) or ssh(
        ["git", "-C", args.remote_repo, "status", "--porcelain"]
    ):
        raise RuntimeError("both source checkouts must be clean")
    report = {
        "revision": revision,
        "local_uname": command(["uname", "-a"]),
        "remote_uname": ssh(["uname", "-a"]),
        "command": os.sys.argv,
        "transport": "native runtime gRPC with mutual TLS over LAN",
    }
    with tempfile.TemporaryDirectory(prefix="mesh-runtime-lan-") as directory:
        root = Path(directory)

        def write(name, value):
            path = root / name
            path.write_text(value)
            path.chmod(0o600)

        def openssl(argv):
            subprocess.run(
                ["openssl", *argv], cwd=root, check=True, capture_output=True
            )

        write(
            "ca.cnf",
            "[req]\nprompt=no\ndistinguished_name=dn\nx509_extensions=ca\n[dn]\nCN=Mesh runtime LAN test CA\n[ca]\nbasicConstraints=critical,CA:TRUE\nkeyUsage=critical,keyCertSign,cRLSign\n",
        )
        openssl(
            [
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
            ]
        )
        for name in ["server", "mac", "mint"]:
            openssl(
                [
                    "req",
                    "-newkey",
                    "rsa:2048",
                    "-nodes",
                    "-keyout",
                    name + ".key",
                    "-out",
                    name + ".csr",
                    "-subj",
                    "/CN=" + name,
                ]
            )
            ext = (
                "basicConstraints=critical,CA:FALSE\nkeyUsage=digitalSignature,keyEncipherment\nextendedKeyUsage="
                + ("serverAuth" if name == "server" else "clientAuth")
                + "\n"
            )
            if name == "server":
                try:
                    ipaddress.IPv4Address(args.hostname)
                    host_san = "IP:" + args.hostname
                except ipaddress.AddressValueError:
                    host_san = "DNS:" + args.hostname
                ext += "subjectAltName=DNS:localhost," + host_san + "\n"
            write("ext.cnf", ext)
            openssl(
                [
                    "x509",
                    "-req",
                    "-in",
                    name + ".csr",
                    "-CA",
                    "ca.pem",
                    "-CAkey",
                    "ca.key",
                    "-CAcreateserial",
                    "-out",
                    name + ".pem",
                    "-days",
                    "1",
                    "-extfile",
                    "ext.cnf",
                ]
            )
        tokens = {name: secrets.token_hex(32) for name in ["operator", "mac", "mint"]}
        principals = []
        for name in tokens:
            principal = {
                "id": name,
                "role": "admin" if name == "operator" else "worker",
                "token_sha256": [hashlib.sha256(tokens[name].encode()).hexdigest()],
                "expires_at": int(time.time()) + 600,
            }
            if name == "operator":
                principal["native_commands"] = ["/usr/bin/true"]
            else:
                key = secrets.token_bytes(32)
                (root / (name + ".identity")).write_bytes(key)
                (root / (name + ".identity")).chmod(0o600)
                principal["worker_id"] = hashlib.sha256(key).hexdigest()
            principals.append(principal)
        write("security.json", json.dumps({"version": 1, "principals": principals}))
        write(
            "execution.json",
            json.dumps({"native_commands": ["/usr/bin/true"], "max_task_seconds": 10}),
        )
        write("remote.json", json.dumps({"token": tokens["mint"]}))
        remote_root = ssh(["mktemp", "-d", "/tmp/mesh-runtime-lan-XXXXXXXX"])
        if not re.fullmatch(r"/tmp/mesh-runtime-lan-[A-Za-z0-9]+", remote_root):
            raise RuntimeError("unexpected temporary directory")
        children = []
        with (root / "local.log").open("w") as log:
            try:
                names = [
                    "ca.pem",
                    "server.pem",
                    "server.key",
                    "mint.pem",
                    "mint.key",
                    "mint.identity",
                    "security.json",
                    "execution.json",
                    "remote.json",
                ]
                command(
                    [
                        "scp",
                        *[root / name for name in names],
                        args.remote + ":" + remote_root + "/",
                    ]
                )
                ssh(["chmod", "600", *[remote_root + "/" + name for name in names]])
                remote = subprocess.Popen(
                    [
                        "ssh",
                        "-o",
                        "BatchMode=yes",
                        args.remote,
                        shlex.join(
                            [
                                "python3",
                                "-u",
                                "-c",
                                REMOTE,
                                remote_root,
                                args.remote_repo + "/target/debug/mesh",
                            ]
                        ),
                    ],
                    stdin=subprocess.PIPE,
                    stdout=subprocess.PIPE,
                    stderr=log,
                    text=True,
                )
                children.append(remote)
                if not select.select([remote.stdout], [], [], 20)[0]:
                    raise RuntimeError("remote controller startup timed out")
                port = remote.stdout.readline().strip()
                if not port.isdigit():
                    raise RuntimeError(
                        "remote controller failed; inspect test process log"
                    )
                url = "https://" + args.hostname + ":" + port
                env = dict(
                    os.environ,
                    MESH_CONTROLLER=url,
                    MESH_CA=str(root / "ca.pem"),
                    MESH_TLS_CERT=str(root / "mac.pem"),
                    MESH_TLS_KEY=str(root / "mac.key"),
                    MESH_OPERATOR_TOKEN=tokens["operator"],
                )
                worker_env = dict(env, MESH_WORKER_TOKEN=tokens["mac"])
                binary = str(ROOT / "target/debug/mesh")
                worker = subprocess.Popen(
                    [
                        binary,
                        "worker",
                        "start",
                        "--identity",
                        str(root / "mac.identity"),
                        "--execution-policy",
                        str(root / "execution.json"),
                        "--no-benchmark",
                        "--name",
                        "mac-lan-test",
                        "--cache-dir",
                        str(root / "cache"),
                    ],
                    cwd=root,
                    env=worker_env,
                    stdout=log,
                    stderr=log,
                )
                children.append(worker)

                def cli(argv):
                    return json.loads(command([binary, *argv], env=env))

                def until(predicate):
                    deadline = time.monotonic() + 30
                    while time.monotonic() < deadline:
                        value = predicate()
                        if value:
                            return value
                        time.sleep(0.25)
                    raise RuntimeError("LAN check did not reach its expected state")

                until(lambda: len(cli(["nodes"])) == 2)
                jobs = []
                for os_name, arch in [
                    ("macos", platform.machine()),
                    ("linux", ssh(["uname", "-m"])),
                ]:
                    job = cli(
                        [
                            "submit",
                            "--os",
                            os_name,
                            "--arch",
                            arch,
                            "--",
                            "/usr/bin/true",
                        ]
                    )
                    result = until(
                        lambda: (
                            value
                            if (value := cli(["inspect", str(job["id"])]))["state"]
                            == "succeeded"
                            else None
                        )
                    )
                    jobs.append(
                        {"id": job["id"], "os": os_name, "state": result["state"]}
                    )
                invalid_env = dict(env, MESH_OPERATOR_TOKEN="0" * 64)
                denied = subprocess.run(
                    [binary, "nodes"], env=invalid_env, capture_output=True, timeout=10
                )
                if denied.returncode == 0 or b"Unauthenticated" not in denied.stderr:
                    raise RuntimeError("invalid bearer token was not rejected")
                no_certificate = dict(env)
                no_certificate.pop("MESH_TLS_CERT")
                no_certificate.pop("MESH_TLS_KEY")
                if (
                    subprocess.run(
                        [binary, "nodes"],
                        env=no_certificate,
                        capture_output=True,
                        timeout=10,
                    ).returncode
                    == 0
                ):
                    raise RuntimeError("client without a certificate was accepted")
                report["jobs"] = jobs
                report["checks"] = [
                    "remote managed mTLS listener",
                    "enrollment of macOS and Linux workers",
                    "platform-targeted native execution",
                    "invalid token rejection",
                    "missing client certificate rejection",
                ]
            finally:
                if len(children) > 1:
                    children[-1].terminate()
                    try:
                        children[-1].wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        children[-1].kill()
                        children[-1].wait()
                if children:
                    remote = children[0]
                    if remote.poll() is None:
                        remote.stdin.close()
                    try:
                        remote.wait(timeout=15)
                    except subprocess.TimeoutExpired:
                        remote.kill()
                        remote.wait()
                ssh(["rm", "-rf", "--", remote_root])
    args.output.write_text(json.dumps(report, indent=2) + "\n")
    print(args.output)


if __name__ == "__main__":
    main()
