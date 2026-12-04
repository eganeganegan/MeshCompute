#!/usr/bin/env python3
"""Drive durable independent GROMACS trajectories and adaptive epochs through Mesh."""

import argparse
import fcntl
import json
import math
import os
import shutil
import subprocess
import tempfile
import time
import uuid
from itertools import pairwise
from pathlib import Path

from md_worker import NAME, atomic, json_bytes, read_mdp, require, sha
from sampling import allocate, diagnostics, seed_for

TERMINAL = {"succeeded", "cancelled", "failed", "lost"}
ADAPTERS = {
    "gromacs-cpu-v1": {
        "requires": "mesh-md-worker,gmx",
        "checkpoint": "gromacs-block-bundle-v1",
    },
}


class Mesh:
    def __init__(self, executable, url):
        self.binary = executable
        self.url = url

    def run(self, *args, command=(), timeout=300):
        arguments = [self.binary, *map(str, args), "--controller", self.url]
        if command:
            arguments += ["--", *map(str, command)]
        result = subprocess.run(
            arguments, capture_output=True, text=True, timeout=timeout, check=False
        )
        if result.returncode:
            raise RuntimeError(result.stderr.strip())
        return json.loads(result.stdout)

    def put(self, path):
        return self.run("artifact", "put", path)["digest"]

    def get(self, artifact, destination):
        if not destination.exists() or sha(destination) != artifact:
            self.run("artifact", "get", artifact, "--output", destination)
        require(
            sha(destination) == artifact,
            "downloaded data differs from committed Mesh artifact",
        )


def plan(raw):
    defaults = {
        "engine": "gromacs-cpu-v1",
        "steps": 5000,
        "stride": 50,
        "chunk_steps": 2500,
        "replicas": 4,
        "epochs": 1,
        "next_replicas": 4,
        "strategy": "fixed",
        "temperatures_K": [300.0],
        "lambda_values": [],
        "seed": 80320,
        "bins": 12,
        "burn_in_steps": 0,
        "js_threshold_bits": 0.1,
    }
    require(
        isinstance(raw, dict) and set(raw) <= {*defaults, "features"},
        "unknown ensemble plan field",
    )
    config = {**defaults, **raw}
    require(
        config["engine"] in ADAPTERS and config["strategy"] in {"fixed", "adaptive"},
        "unsupported engine or strategy",
    )
    for key, minimum, maximum in (
        ("steps", 1, 10**9),
        ("chunk_steps", 1, 10**9),
        ("stride", 1, 10**7),
        ("replicas", 1, 256),
        ("next_replicas", 1, 256),
        ("epochs", 1, 100),
        ("seed", 0, 2**63 - 1),
        ("bins", 2, 36),
        ("burn_in_steps", 0, 10**9),
    ):
        require(
            type(config[key]) is int and minimum <= config[key] <= maximum,
            f"invalid {key}",
        )
    require(
        config["steps"] >= config["chunk_steps"]
        and not config["steps"] % config["stride"]
        and not config["chunk_steps"] % config["stride"]
        and config["burn_in_steps"] < config["steps"]
        and config["steps"] // config["stride"] <= 10000
        and math.ceil(config["steps"] / config["chunk_steps"]) <= 100,
        "use aligned output strides, at most 100 blocks and 10,001 frames",
    )
    require(
        type(config["js_threshold_bits"]) in (float, int)
        and 0 < config["js_threshold_bits"] <= 1,
        "invalid JSD threshold",
    )
    features = config.get("features")
    require(
        isinstance(features, list)
        and 1 <= len(features) <= 3
        and all(
            isinstance(group, list)
            and len(group) == 4
            and all(type(atom) is int and atom > 0 for atom in group)
            and len(set(group)) == 4
            for group in features
        ),
        "configure one to three ordered 1-based dihedral atom quadruplets",
    )
    temps = config["temperatures_K"]
    require(
        isinstance(temps, list)
        and 1 <= len(temps) <= 16
        and all(type(temp) in (float, int) and 0 < temp <= 2000 for temp in temps)
        and len(set(temps)) == len(temps),
        "invalid temperature sweep",
    )
    values = config["lambda_values"]
    require(
        isinstance(values, list)
        and len(values) <= 64
        and all(type(value) in (float, int) and 0 <= value <= 1 for value in values)
        and all(a < b for a, b in pairwise(values)),
        "lambda states must be strictly increasing in [0,1]",
    )
    require(
        not values or (len(values) >= 2 and config["strategy"] == "fixed"),
        "keep adaptive coverage runs separate from alchemical windows",
    )
    return config


def prepare(source, output):
    require(not output.exists(), "choose a new prepared system directory")
    needed = ("start.gro", "base.mdp", "topol.top")
    require(
        all((source / name).is_file() for name in needed),
        "system needs start.gro, base.mdp, and topol.top",
    )
    files = {}
    with tempfile.TemporaryDirectory(dir=output.parent) as scratch:
        destination = Path(scratch) / "system"
        destination.mkdir()
        for path in sorted(source.rglob("*")):
            relative = path.relative_to(source)
            require(
                all(NAME.fullmatch(part) for part in relative.parts)
                and not path.is_symlink(),
                f"invalid input path {relative}",
            )
            if path.is_file():
                require(
                    relative.as_posix() != "manifest.json", "manifest.json is reserved"
                )
                if path.suffix in (".top", ".itp"):
                    for line in path.read_text().splitlines():
                        if line.lstrip().startswith("#include"):
                            value = (
                                line.lstrip()[len("#include") :]
                                .strip()
                                .split(";", 1)[0]
                                .strip()
                            )
                            require(
                                len(value) >= 3
                                and value[0] == value[-1] == '"'
                                and all(
                                    NAME.fullmatch(x) for x in value[1:-1].split("/")
                                ),
                                "topology includes must use relative packaged paths",
                            )
                copy = destination / relative
                copy.parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(path, copy)
                files[relative.as_posix()] = sha(copy)
            else:
                require(path.is_dir(), "special system file")
        require(len(files) <= 2000, "too many system files")
        require(
            "dt" in read_mdp(destination / "base.mdp"),
            "base.mdp requires an explicit timestep",
        )
        (destination / "manifest.json").write_bytes(
            json_bytes({"schema": 1, "files": files})
        )
        destination.rename(output)
    return {
        "system": str(output),
        "sha256": sha(output / "manifest.json"),
        "files": len(files),
    }


def replicas(state, config, epoch, run_dir):
    for group, temperature in enumerate(config["temperatures_K"]):
        for window in range(len(config["lambda_values"]) or 1):
            lambda_state = window if config["lambda_values"] else None
            condition = f"t{group}-w{window}"
            count = config["replicas"] if epoch == 0 else config["next_replicas"]
            choices = [(None, None, None)] * count
            if epoch and config["strategy"] == "adaptive":
                choices = allocate(
                    records(state, run_dir, condition), config["bins"], count
                )
            for i, (cluster, parent, frame) in enumerate(choices):
                name = f"{condition}-e{epoch}-r{i}"
                spec = {
                    **{
                        key: config[key]
                        for key in (
                            "engine",
                            "steps",
                            "stride",
                            "chunk_steps",
                            "bins",
                            "features",
                            "burn_in_steps",
                            "lambda_values",
                        )
                    },
                    "id": name,
                    "epoch": epoch,
                    "condition": condition,
                    "temperature_K": temperature,
                    "lambda": lambda_state,
                    "seed": seed_for(config["seed"], name),
                    "root": parent["root"] if parent else name,
                    "parent": {
                        "id": parent["id"],
                        "step": frame["step"],
                        "bin": cluster,
                    }
                    if parent
                    else None,
                    "start_sha256": None,
                    "system_sha256": state["system_sha256"],
                    "runner_sha256": state["runner_sha256"],
                    "cpus": state["settings"]["cpus"],
                }
                if parent:
                    path = run_dir / "ledger" / f"{name}.gro"
                    atomic(path, frame["coordinates"].encode())
                    spec["start_sha256"] = sha(path)
                state["replicas"][name] = {"spec": spec, "stage": "simulate"}
    state["epoch"] = epoch


def records(state, directory, condition):
    output = []
    for name, row in state["replicas"].items():
        spec = row["spec"]
        if spec["condition"] != condition or row["stage"] != "done":
            continue
        path = directory / "analysis" / f"{name}.json"
        require(
            sha(path) == row["analysis_digest"], f"committed analysis changed: {name}"
        )
        output.append(
            {
                **json.loads(path.read_bytes()),
                "id": name,
                "root": spec["root"],
                "epoch": spec["epoch"],
                "accepted_seconds": row["accepted_seconds"],
            }
        )
    return output


def submit(mesh, state, row, args):
    spec = row["spec"]
    stage = row["stage"]
    run_dir = args.run_dir
    adapter = ADAPTERS[spec["engine"]]
    key = uuid.uuid5(uuid.UUID(state["run_id"]), f"{spec['id']}:{stage}").hex
    options = [
        "--any-platform",
        "--requires",
        adapter["requires"],
        "--labels",
        args.pool,
        "--request-id",
        key,
        "--attempts",
        str(args.attempts),
        "--retry-worker-errors",
    ]
    if stage == "simulate":
        path = run_dir / "ledger" / f"{spec['id']}.json"
        atomic(path, json_bytes(spec))
        spec_digest = mesh.put(path)
        inputs = [f"{state['system_digest']}=system", f"{spec_digest}=spec.json"]
        if spec["start_sha256"]:
            start = run_dir / "ledger" / f"{spec['id']}.gro"
            require(
                sha(start) == spec["start_sha256"],
                "adaptive start changed before upload",
            )
            inputs.append(f"{mesh.put(start)}=selected.gro")
        options += [
            "--cpus",
            str(args.cpus),
            "--mem",
            f"{args.memory_mib}M",
            "--checkpoint",
            "restart.tar",
            "--checkpoint-format",
            adapter["checkpoint"],
            "--checkpoint-interval-ms",
            str(args.checkpoint_ms),
            "--resume-argv",
            json.dumps([args.runner, "simulate", "{checkpoint}"]),
            "--input",
            ",".join(inputs),
            "--output",
            "simulation.tar",
        ]
    else:
        options += [
            "--cpus",
            "1",
            "--mem",
            f"{args.memory_mib}M",
            "--input",
            f"{row['trajectory_digest']}=simulation.tar",
            "--output",
            "analysis.json",
        ]
    job = mesh.run("submit", *options, command=[args.runner, stage])
    row["active"] = {
        "job": job["id"],
        "submitted_ms": job["submitted_at_ms"],
        "task": job["task"],
    }


def reconcile(mesh, state, row, args):
    active = row["active"]
    job = mesh.run("inspect", active["job"])
    require(
        job["submitted_at_ms"] == active["submitted_ms"]
        and job["task"] == active["task"],
        "Mesh job identity changed",
    )
    if job["state"] not in TERMINAL:
        return False
    stage = row["stage"]
    row[stage] = {
        "job": job["id"],
        "worker": job["worker_id"],
        "attempt": job["attempt"],
        "result": job["result"],
        "last_checkpoint": job["latest_checkpoint"],
        "execution_metadata": job["execution_metadata"],
        "outputs": job["outputs"],
    }
    if job["state"] != "succeeded":
        row["error"] = job["reason"] or job["result"] or job["state"]
        row["stage"] = "failed"
    else:
        artifacts = {
            item["path"]: item["artifact"]["digest"] for item in job["outputs"]
        }
        if stage == "simulate":
            row["trajectory_digest"] = artifacts["simulation.tar"]
            row["stage"] = "analyze"
        else:
            artifact = artifacts["analysis.json"]
            target = args.run_dir / "analysis" / f"{row['spec']['id']}.json"
            mesh.get(artifact, target)
            analysis = json.loads(target.read_bytes())
            require(
                analysis["trajectory_sha256"] == row["trajectory_digest"]
                and analysis["simulation"]["spec"] == row["spec"]
                and analysis["simulation"]["completed_steps"] == row["spec"]["steps"]
                and analysis["worker"]["runner_sha256"] == state["runner_sha256"],
                "analysis failed lineage verification",
            )
            row["analysis_digest"] = artifact
            row["accepted_seconds"] = time.time() - state["started"]
            row["stage"] = "done"
    del row["active"]
    return True


def summarize(state, config, args):
    summaries = {}
    occupancy = {}
    elapsed = max(0.001, state.get("ended", time.time()) - state["started"])
    workers = {}
    for condition in sorted(
        {row["spec"]["condition"] for row in state["replicas"].values()}
    ):
        collection = records(state, args.run_dir, condition)
        if not collection:
            continue
        summaries[condition] = diagnostics(
            collection, config["bins"], config["js_threshold_bits"], config["seed"]
        )
        summaries[condition]["temperature_K"] = collection[0]["simulation"]["spec"][
            "temperature_K"
        ]
        summaries[condition]["lambda"] = collection[0]["simulation"]["spec"]["lambda"]
        for record in collection:
            simulation = record["simulation"]
            row = state["replicas"][record["id"]]
            worker = row["simulate"]["worker"]
            usage = workers.setdefault(
                worker,
                {
                    "trajectory_count": 0,
                    "mdrun_seconds": 0.0,
                    "host": simulation["worker"]["host"],
                    "arch": simulation["worker"]["arch"],
                },
            )
            usage["trajectory_count"] += 1
            # Runtime duration counts only the accepted attempt. It cannot identify
            # how much of a discarded attempt executed on an unavailable worker.
            duration = row["simulate"]["result"]["duration_ms"] / 1000
            occupancy[worker] = occupancy.get(worker, 0) + duration * args.cpus
            usage["mdrun_seconds"] += simulation["mdrun_seconds"]
    for worker, usage in workers.items():
        usage["committed_attempt_slot_seconds"] = occupancy[worker]
        if worker in state["worker_slots"]:
            usage["simulation_slot_fraction"] = occupancy[worker] / (
                elapsed * state["worker_slots"][worker]
            )
    simulated_ns = sum(item["simulated_ns"] for item in summaries.values())
    output = {
        "schema": 1,
        "strategy": config["strategy"],
        "elapsed_seconds": elapsed,
        "aggregate_simulated_ns": simulated_ns,
        "aggregate_ns_per_day": simulated_ns / elapsed * 86400,
        "conditions": summaries,
        "workers": workers,
        "energy_joules": None,
        "committed_trajectories": sum(
            row["stage"] == "done" for row in state["replicas"].values()
        ),
        "failed": {
            name: row["error"]
            for name, row in state["replicas"].items()
            if row["stage"] == "failed"
        },
    }
    atomic(args.run_dir / "summary.json", json_bytes(output))
    return output


def run(args):
    require(
        Path(args.runner).is_absolute() and NAME.fullmatch(args.pool),
        "provide an installed absolute runner and pool label",
    )
    require(
        1 <= args.parallel <= 64 and 1 <= args.cpus <= 128 and 1 <= args.attempts <= 5,
        "invalid resource request",
    )
    require(
        100 <= args.checkpoint_ms <= 3600000
        and args.deadline > 0
        and args.memory_mib > 0,
        "invalid run settings",
    )
    config = plan(json.loads(args.plan.read_bytes()))
    mesh = Mesh(args.mesh, args.controller)
    directory = args.run_dir
    for child in ("ledger", "analysis"):
        (directory / child).mkdir(parents=True, exist_ok=True)
    state_path = directory / "state.json"
    with (directory / ".lock").open("ab") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        contract = {
            "plan": config,
            "controller": args.controller,
            "pool": args.pool,
            "runner": args.runner,
            "cpus": args.cpus,
            "parallel": args.parallel,
            "memory_mib": args.memory_mib,
            "checkpoint_ms": args.checkpoint_ms,
            "attempts": args.attempts,
            "system_sha256": sha(args.system / "manifest.json"),
            "runner_sha256": sha(Path(__file__).with_name("md_worker.py")),
        }
        if state_path.exists():
            state = json.loads(state_path.read_bytes())
            require(
                state["settings"] == contract,
                "resume requires the original run contract",
            )
        else:
            slots = {}
            for node in mesh.run("nodes", "--limit", 100):
                caps = (node.get("capabilities") or {}).get("capacity") or {}
                if node["online"] and args.pool in caps.get("labels", []):
                    slots[node["id"]] = caps["cpu_slots"]
            require(slots, f"no online workers advertise pool {args.pool}")
            state = {
                "run_id": uuid.uuid4().hex,
                "settings": contract,
                "started": time.time(),
                "system_sha256": contract["system_sha256"],
                "runner_sha256": contract["runner_sha256"],
                "system_digest": mesh.put(args.system),
                "replicas": {},
                "worker_slots": slots,
            }
            replicas(state, config, 0, directory)
            atomic(state_path, json_bytes(state))
        deadline = time.monotonic() + args.deadline
        while time.monotonic() < deadline:
            if "ended" in state:
                return summarize(state, config, args)
            for row in state["replicas"].values():
                if "active" in row and reconcile(mesh, state, row, args):
                    atomic(state_path, json_bytes(state))
            eligible = [
                row
                for row in state["replicas"].values()
                if row["stage"] in {"simulate", "analyze"}
            ]
            active = sum("active" in row for row in eligible)
            for row in eligible:
                if active >= args.parallel:
                    break
                if "active" not in row:
                    submit(mesh, state, row, args)
                    atomic(state_path, json_bytes(state))
                    active += 1
            if not eligible:
                if (
                    any(row["stage"] == "failed" for row in state["replicas"].values())
                    or state["epoch"] + 1 == config["epochs"]
                ):
                    state["ended"] = time.time()
                    atomic(state_path, json_bytes(state))
                    return summarize(state, config, args)
                replicas(state, config, state["epoch"] + 1, directory)
                atomic(state_path, json_bytes(state))
                continue
            time.sleep(0.2)
    raise RuntimeError("driver timeout; resume with the same run directory")


def arguments(parser):
    parser.add_argument("system", type=Path)
    parser.add_argument("plan", type=Path)
    parser.add_argument("--run-dir", type=Path, required=True)
    parser.add_argument("--mesh", default="mesh")
    parser.add_argument(
        "--controller",
        default=os.environ.get("MESH_CONTROLLER", "http://127.0.0.1:50051"),
    )
    parser.add_argument("--runner", required=True)
    parser.add_argument("--pool", required=True)
    parser.add_argument("--parallel", type=int, default=4)
    parser.add_argument("--cpus", type=int, default=1)
    parser.add_argument("--memory-mib", type=int, default=256)
    parser.add_argument("--attempts", type=int, default=3)
    parser.add_argument("--checkpoint-ms", type=int, default=1000)
    parser.add_argument("--deadline", type=float, default=3600)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    package = commands.add_parser("prepare")
    package.add_argument("source", type=Path)
    package.add_argument("output", type=Path)
    arguments(commands.add_parser("run"))
    args = parser.parse_args()
    try:
        output = (
            prepare(args.source, args.output)
            if args.command == "prepare"
            else run(args)
        )
        print(json.dumps(output, indent=2, allow_nan=False))
        return 2 if output.get("failed") else 0
    except (
        OSError,
        ValueError,
        TypeError,
        KeyError,
        RuntimeError,
        subprocess.SubprocessError,
    ) as error:
        parser.exit(1, f"ensemble: {error}\n")
    except KeyboardInterrupt:
        parser.exit(130, "driver interrupted; reuse the run directory to continue\n")


if __name__ == "__main__":
    raise SystemExit(main())
