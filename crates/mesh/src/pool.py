"""Offline pairing for one trusted Mesh pool. Exchange files over authenticated SSH."""

import argparse
import fcntl
import hashlib
import json
import os
import re
import secrets
import subprocess
import tempfile
import time
from pathlib import Path


def digest(data):
    return hashlib.sha256(data).hexdigest()


def put(path, value):
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as f:
        f.write(value if isinstance(value, bytes) else json.dumps(value).encode())
        f.flush()
        os.fsync(f.fileno())
    os.replace(f.name, path)


def read(path):
    return json.loads(path.read_bytes())


def check(ok):
    if not ok:
        raise ValueError("invalid, expired, mismatched or consumed pairing data")


def cert(root, name, host=None):
    def run(*args):
        subprocess.run(["openssl", *args], cwd=root, check=True, capture_output=True)

    if name == "ca":
        put(
            root / "ca.cnf",
            b"[req]\nprompt=no\ndistinguished_name=dn\nx509_extensions=ca\n[dn]\nCN=Mesh CA\n[ca]\nbasicConstraints=critical,CA:TRUE\nkeyUsage=critical,keyCertSign,cRLSign\n",
        )
        run(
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
            "365",
            "-config",
            "ca.cnf",
        )
        return
    run(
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
    )
    usage = (
        "clientAuth"
        if not host
        else "serverAuth\nsubjectAltName=DNS:localhost,DNS:" + host
    )
    put(
        root / "ext",
        (
            "basicConstraints=critical,CA:FALSE\nkeyUsage=digitalSignature,keyEncipherment\nextendedKeyUsage="
            + usage
            + "\n"
        ).encode(),
    )
    run(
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
        "30",
        "-extfile",
        "ext",
    )


def principal(name, token_hash):
    return {
        "id": name,
        "role": "worker",
        "token_sha256": [token_hash],
        "expires_at": int(time.time()) + 29 * 86400,
    }


def initialize(root, host, commands):
    check(re.fullmatch("[a-zA-Z0-9][a-zA-Z0-9.-]*", host))
    if root.exists():
        check(
            read(root / "host") == host
            and read(root / "policy")["principals"][0]["native_commands"] == commands
        )
        return
    with tempfile.TemporaryDirectory(dir=root.parent) as d:
        tmp = Path(d)
        cert(tmp, "ca")
        cert(tmp, "server", host)
        cert(tmp, "admin")
        token = secrets.token_hex(32)
        put(tmp / "token", token)
        put(tmp / "host", host)
        admin = principal("admin", digest(token.encode()))
        admin.update(role="admin", native_commands=commands)
        put(tmp / "policy", {"version": 1, "principals": [admin]})
        tmp.rename(root)


def invite(root, out):
    secret = secrets.token_hex(32)
    ticket = {
        "pool": digest((root / "ca.pem").read_bytes()),
        "host": read(root / "host"),
        "expires": int(time.time()) + 600,
    }
    put(root / digest(secret.encode()), ticket)
    put(out, dict(ticket, secret=secret))


def redeem(root, request, out):
    req = read(request)
    ticket = req["ticket"]
    key = digest(ticket.pop("secret").encode())
    if not (root / key).exists():
        raise ValueError("invitation already consumed or belongs to another controller")
    check(ticket == read(root / key) and ticket["expires"] > time.time())
    worker = req["worker"]
    check(all(re.fullmatch("[a-f0-9]{64}", x) for x in (worker, req["hash"])))
    policy = read(root / "policy")
    check(
        len(policy["principals"]) < 256
        and all(
            p["id"] != key
            and p.get("worker_id") != worker
            and req["hash"] not in p["token_sha256"]
            for p in policy["principals"]
        )
    )
    with tempfile.TemporaryDirectory(dir=root) as d:
        tmp = Path(d)
        for name in ("ca.pem", "ca.key"):
            (tmp / name).symlink_to(root / name)
        cert(tmp, "client")
        reply = dict(
            worker=worker,
            **{
                n: (tmp / n).read_text() for n in ("ca.pem", "client.pem", "client.key")
            },
        )
        policy["principals"].append(dict(principal(key, req["hash"]), worker_id=worker))
        check(ticket["expires"] > time.time())
        # Consume before authorizing. A crash here requires a fresh invitation.
        (root / key).unlink()
        put(root / "policy", policy)
        put(out, reply)


def join(root, source, out, commands):
    data = read(source)
    if out:
        if data["expires"] <= time.time():
            raise ValueError("invitation expired, request a new mesh invite")
        if not root.exists():
            with tempfile.TemporaryDirectory(dir=root.parent) as d:
                tmp = Path(d)
                put(tmp / "identity", secrets.token_bytes(32))
                put(tmp / "token", secrets.token_hex(32))
                put(tmp / "host", data["host"])
                put(tmp / "pool", data["pool"])
                put(
                    tmp / "execution",
                    {"native_commands": commands, "max_task_seconds": 86400},
                )
                tmp.rename(root)
        check(
            read(root / "pool") == data["pool"]
            and read(root / "host") == data["host"]
            and read(root / "execution")["native_commands"] == commands
        )
        print("Allowed native commands", commands, flush=True)
        put(
            out,
            {
                "ticket": data,
                "worker": digest((root / "identity").read_bytes()),
                "hash": digest(read(root / "token").encode()),
            },
        )
    else:
        check(
            digest(data["ca.pem"].encode()) == read(root / "pool")
            and data["worker"] == digest((root / "identity").read_bytes())
        )
        for n in ("ca.pem", "client.pem", "client.key"):
            put(root / n, data[n].encode())


def environment(root, worker):
    name = "client" if worker else "admin"
    host = read(root / "host") if worker else "localhost"
    env = dict(
        os.environ,
        MESH_CONTROLLER="https://" + host + ":50051",
        MESH_CA=str(root / "ca.pem"),
        MESH_TLS_CERT=str(root / (name + ".pem")),
        MESH_TLS_KEY=str(root / (name + ".key")),
    )
    env["MESH_WORKER_TOKEN" if worker else "MESH_OPERATOR_TOKEN"] = read(root / "token")
    return env


def worker_args(binary, root, name, slots):
    allowed = read(root / "execution")["native_commands"]
    print("Allowed native commands", allowed, flush=True)
    probes = sorted({Path(path).name for path in allowed})
    return [
        binary,
        "worker",
        "start",
        "--name",
        name,
        "--identity",
        "identity",
        "--execution-policy",
        "execution",
        "--probe-executables",
        ",".join(probes),
        "--max-concurrency",
        str(slots),
        "--no-benchmark",
    ]


def serve(binary, root, local, a):
    import signal

    def stop(*_):
        raise SystemExit(0)

    signal.signal(signal.SIGTERM, stop)
    args = [
        binary,
        "controller",
        "start",
        "--listen",
        "127.0.0.1:50051" if read(root / "host") == "localhost" else "0.0.0.0:50051",
        "--tls-cert",
        "server.pem",
        "--tls-key",
        "server.key",
        "--client-ca",
        "ca.pem",
        "--security-policy",
        "policy",
    ]
    if a.interactive:
        worker_id = digest((local / "identity").read_bytes())
        put(
            root / "interactive.json",
            {
                "workers": {
                    worker_id: {
                        "minimum_battery_percent": 25,
                        "pause_at_thermal_state": "serious",
                        "pause_at_temperature_celsius": 85,
                        "unknown_telemetry": "pause",
                    }
                }
            },
        )
        args += ["--scheduling-config", "interactive.json"]
    children = []
    try:
        server = subprocess.Popen(args, cwd=root, stdout=subprocess.PIPE, text=True)
        children.append(server)
        url = server.stdout.readline().strip()
        if not url.startswith("https:"):
            raise ValueError(
                "controller failed to start, check port 50051 and pool lock"
            )
        print(url, flush=True)
        env = environment(local, True)
        env["MESH_CONTROLLER"] = "https://localhost:50051"
        children.append(
            subprocess.Popen(
                worker_args(binary, local, a.name, a.slots), cwd=local, env=env
            )
        )
        while all(child.poll() is None for child in children):
            time.sleep(0.3)
        raise ValueError("controller or worker stopped")
    except KeyboardInterrupt:
        pass
    finally:
        for child in reversed(children):
            if child.poll() is None:
                child.terminate()
            child.wait()


def main(binary, action, args):
    os.umask(0o077)
    home = Path(os.environ.get("MESH_HOME", Path.home() / ".mesh")).absolute()
    root = home / "pool"
    local = home / "local"
    remote = home / "joined"
    if not Path(os.environ.get("MESH_HOME", home)).is_absolute():
        raise ValueError("MESH_HOME must be absolute")
    if action == "operator":
        os.execve(binary, [binary, *args], environment(root, False))
    p = argparse.ArgumentParser(prog="mesh " + action, description=__doc__)
    if action == "init":
        p.add_argument("--host", help="controller DNS name, defaults to loopback")
        p.add_argument(
            "--grant",
            action="append",
            help="additional remote absolute executable path",
        )
        p.add_argument("--interactive", action="store_true")
    if action == "invite":
        p.add_argument("--redeem", type=Path, help="worker request to redeem")
        p.add_argument("out", type=Path)
    else:
        p.add_argument(
            "--allow", action="append", help="absolute executable path allowed locally"
        )
        p.add_argument("--name", default="mac" if action == "init" else "linux")
        p.add_argument("--slots", type=int, default=1)
    if action == "join":
        p.add_argument("source", type=Path, nargs="?")
        p.add_argument("request", type=Path, nargs="?")
    a = p.parse_args(args)
    home.mkdir(parents=True, exist_ok=True)
    check(home.stat().st_uid == os.geteuid() and not home.stat().st_mode & 0o077)
    with (home / "pair.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        if action == "invite":
            if a.out.exists():
                p.error("choose a new output file")
            if a.redeem:
                redeem(root, a.redeem, a.out)
                # The managed controller reloads its policy every second.
                time.sleep(1.2)
            else:
                invite(root, a.out)
            return
        worker = local if action == "init" else remote
        commands = a.allow or (
            read(worker / "execution")["native_commands"]
            if worker.exists()
            else ["/usr/bin/true"]
        )
        grants = commands + (getattr(a, "grant", None) or [])
        check(
            len(grants) <= 128
            and all(re.fullmatch(r"/[a-zA-Z0-9_./-]{1,1023}", x) for x in grants)
        )
        if action == "init":
            if root.exists() and not a.grant and not a.allow:
                grants = read(root / "policy")["principals"][0]["native_commands"]
            initialize(
                root,
                a.host or (read(root / "host") if root.exists() else "localhost"),
                grants,
            )
            if not local.exists():
                with tempfile.TemporaryDirectory(dir=home) as d:
                    tmp = Path(d)
                    invite(root, tmp / "ticket")
                    join(tmp / "worker", tmp / "ticket", tmp / "request", commands)
                    redeem(root, tmp / "request", tmp / "reply")
                    join(tmp / "worker", tmp / "reply", None, commands)
                    (tmp / "worker").rename(local)
            check(read(local / "execution")["native_commands"] == commands)
        elif a.source:
            if not a.request and a.allow:
                p.error("set --allow when creating the request")
            if a.request and a.request.exists():
                p.error("choose a new request file")
            join(remote, a.source, a.request, commands)
            if a.request:
                return
    if action == "init":
        serve(binary, root, local, a)
    else:
        os.chdir(remote)
        os.execve(
            binary,
            worker_args(binary, remote, a.name, a.slots),
            environment(remote, True),
        )


if __name__ == "__main__":
    import sys

    try:
        main(sys.argv[1], sys.argv[2], sys.argv[3:])
    except (KeyError, ValueError, OSError, subprocess.CalledProcessError) as e:
        sys.exit("mesh: " + str(e))
