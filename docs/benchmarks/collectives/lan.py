#!/usr/bin/env python3
"""Two-host TLS verification/measurement, optionally staging real Metal memory locally.
Run only after the identical source revision has been pushed and checked out remotely.
"""
import sys
sys.dont_write_bytecode = True
import argparse
import json
import os
from pathlib import Path
import secrets
import shlex
import subprocess
import tempfile
import time
from run import cases, command, manifest, source_metadata


def ssh(host, args):
    return command(["ssh", "-o", "BatchMode=yes", host, shlex.join(args)])


def certificates(directory):
    config = directory / "cert.cnf"
    config.write_text("[req]\ndistinguished_name=dn\nx509_extensions=ca\nprompt=no\n[dn]\nCN=mesh-collective-benchmark\n[ca]\nbasicConstraints=critical,CA:TRUE\nkeyUsage=critical,keyCertSign,cRLSign\n[leaf]\nbasicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\nextendedKeyUsage=serverAuth,clientAuth\nsubjectAltName=DNS:mesh-collective\n")
    command(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", str(directory/"ca.key"),
             "-out", str(directory/"ca.pem"), "-days", "1", "-config", str(config)])
    for name in ["local", "remote"]:
        command(["openssl", "req", "-newkey", "rsa:2048", "-nodes", "-keyout", str(directory/f"{name}.key"),
                 "-out", str(directory/f"{name}.csr"), "-config", str(config)])
        command(["openssl", "x509", "-req", "-in", str(directory/f"{name}.csr"), "-CA", str(directory/"ca.pem"),
                 "-CAkey", str(directory/"ca.key"), "-CAcreateserial", "-out", str(directory/f"{name}.pem"),
                 "-days", "1", "-extfile", str(config), "-extensions", "leaf"])


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--binary", required=True)
    p.add_argument("--remote", default="anthony@mint-lan")
    p.add_argument("--remote-repo", default="/home/anthony/MeshCompute")
    p.add_argument("--local-ip", required=True)
    p.add_argument("--remote-ip", required=True)
    p.add_argument("--ranks-per-host", type=int, default=1)
    p.add_argument("--port", type=int, default=34560)
    p.add_argument("--elements", nargs="+", type=int, default=[0, 1, 128, 8192, 131072])
    p.add_argument("--iterations", type=int, default=20)
    p.add_argument("--warmup", type=int, default=5)
    p.add_argument("--metal-local", action="store_true")
    p.add_argument("--power-state", required=True)
    p.add_argument("--output", required=True)
    a = p.parse_args()
    if not 1 <= a.ranks_per_host <= 32: p.error("ranks-per-host must be 1..32")
    local_revision = command(["git", "rev-parse", "HEAD"])
    remote_revision = ssh(a.remote, ["git", "-C", a.remote_repo, "rev-parse", "HEAD"])
    if local_revision != remote_revision: raise RuntimeError("remote revision differs; push and fast-forward before LAN verification")
    if command(["git", "status", "--porcelain"]) or ssh(a.remote, ["git", "-C", a.remote_repo, "status", "--porcelain"]):
        raise RuntimeError("LAN source checkouts must be clean")
    n = a.ranks_per_host*2
    group = manifest([f"{a.local_ip if rank<a.ranks_per_host else a.remote_ip}:{a.port+rank}" for rank in range(n)],
                     f"{a.local_ip}:{a.port+n}", ["mac" if rank<a.ranks_per_host else "mint" for rank in range(n)])
    for rank, member in enumerate(group["members"]):
        member["architecture"] = "aarch64" if rank<a.ranks_per_host else "x86_64"
    local_plan = list(cases(n, a.elements, a.iterations, a.warmup, a.metal_local))
    remote_plan = [{**case, "metal": False} for case in local_plan]
    report = {"schema_version": 1, "environment": source_metadata(), "remote_environment": {
        "revision": remote_revision, "uname": ssh(a.remote,["uname","-a"]),
        "rustc": ssh(a.remote,["rustc","-Vv"]), "cargo": ssh(a.remote,["cargo","-V"]),
        "cpu": ssh(a.remote,["lscpu"]), "memory": ssh(a.remote,["cat","/proc/meminfo"])},
        "power_state": a.power_state, "transport": "direct peer TCP/mutual TLS LAN", "manifest": group,
        "command": __import__("sys").argv, "trials": []}
    with tempfile.TemporaryDirectory(prefix="mesh-collective-lan-") as tmp:
        directory = Path(tmp)
        certificates(directory)
        (directory/"group.json").write_text(json.dumps(group))
        (directory/"local-plan.json").write_text(json.dumps(local_plan))
        (directory/"remote-plan.json").write_text(json.dumps(remote_plan))
        remote_dir = ssh(a.remote,["mktemp","-d","/tmp/mesh-collective-lan-XXXXXXXX"])
        processes, streams = [], []
        try:
            files = [directory/name for name in ["group.json","remote-plan.json","ca.pem","remote.pem","remote.key"]]
            command(["scp", *map(str,files), f"{a.remote}:{remote_dir}/"])
            token = secrets.token_hex(32)
            for rank in range(n):
                local = rank < a.ranks_per_host
                root = str(directory) if local else remote_dir
                config = {"MESH_GROUP_TOKEN":token,"MESH_COLLECTIVE_CA":root+"/ca.pem",
                          "MESH_COLLECTIVE_CERT":root+("/local.pem" if local else "/remote.pem"),
                          "MESH_COLLECTIVE_KEY":root+("/local.key" if local else "/remote.key")}
                binary = str(Path(a.binary).resolve()) if local else a.remote_repo+"/target/release/mesh-collective"
                args = [binary,root+"/group.json",str(rank),root+("/local-plan.json" if local else "/remote-plan.json")]
                # Remote capabilities go over stdin rather than appearing in ssh argv.
                if not local:
                    setup = "".join(f"export {key}={shlex.quote(value)}\n" for key,value in config.items()) + "exec "+shlex.join(args)+"\n"
                    args = ["ssh","-o","BatchMode=yes",a.remote,"sh -s"]
                out=(directory/f"rank-{rank}.jsonl").open("w+");err=(directory/f"rank-{rank}.stderr").open("w+")
                streams.append((out,err))
                proc=subprocess.Popen(args,stdout=out,stderr=err,stdin=subprocess.PIPE if not local else subprocess.DEVNULL,
                                      env={**os.environ,**config} if local else None, text=True)
                processes.append(proc)
                if not local: proc.stdin.write(setup);proc.stdin.close()
            deadline=time.monotonic()+max(120,len(local_plan)*(a.iterations+a.warmup)*10)
            while any(proc.poll() is None for proc in processes):
                if any(proc.poll() not in (None,0) for proc in processes): raise RuntimeError("LAN rank failed")
                if time.monotonic()>deadline: raise TimeoutError("LAN verification deadline")
                time.sleep(0.05)
            if any(proc.returncode for proc in processes): raise RuntimeError("LAN rank failed")
            records=[]
            for out,_ in streams:out.seek(0);records.append([json.loads(line) for line in out])
            for i,case in enumerate(local_plan):
                report["trials"].append({"case":case,"ranks":n,"rank_max_samples_ns":[max(rank[i]["samples_ns"][j] for rank in records) for j in range(a.iterations)],"rank_records":[rank[i] for rank in records]})
            Path(a.output).write_text(json.dumps(report,indent=2)+"\n")
        except BaseException as error:
            report["failure"] = str(error)
            report["partial_rank_records"] = []
            for out,err in streams:
                out.seek(0)
                report["partial_rank_records"].append([json.loads(line) for line in out if line.strip()])
                err.seek(0);print(err.read(),file=__import__("sys").stderr)
            Path(a.output).write_text(json.dumps(report,indent=2)+"\n")
            raise
        finally:
            for proc in processes:
                if proc.poll() is None:proc.kill()
            for proc in processes:proc.wait()
            # Only remove the dedicated temporary credential/fixture directory.
            ssh(a.remote,["rm","-rf","--",remote_dir])
            for out,err in streams:out.close();err.close()
    print(a.output)


if __name__=="__main__":main()
