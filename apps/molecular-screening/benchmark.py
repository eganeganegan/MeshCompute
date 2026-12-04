#!/usr/bin/env python3
"""Run balanced screening trials on an already provisioned MeshCompute cluster."""

import argparse
import csv
import json
import os
import platform
import sqlite3
import statistics
import subprocess
import sys
from pathlib import Path

from screen import Mesh
from screen_worker import atomic_bytes, digest, encoded, require


def run_case(args, name, policy, pool, workers, trial):
    directory = args.output / f"{trial:02d}-{name}"
    command = [
        sys.executable,
        str(Path(__file__).with_name("screen.py")),
        "run",
        str(args.dataset),
        "--mesh",
        args.mesh,
        "--controller",
        args.controller,
        "--pool",
        pool,
        "--runner",
        args.runner,
        "--policy",
        policy,
        "--run-dir",
        str(directory),
        "--cpus",
        str(args.cpus),
        "--memory-mib",
        str(args.memory_mib),
        "--initial-batch",
        str(args.initial_batch),
        "--max-batch",
        str(args.max_batch),
        "--target-seconds",
        str(args.target_seconds),
        "--deadline",
        str(args.deadline),
        "--poll",
        str(args.poll),
    ]
    if workers:
        command += ["--workers", *workers]
    mesh = Mesh(args.mesh, args.controller)
    before = mesh.call("artifact", "inventory")["metrics"]
    summary = json.loads(
        subprocess.check_output(command, text=True, timeout=args.deadline + 120)
    )
    after = mesh.call("artifact", "inventory")["metrics"]
    with (directory / "ranking.csv").open(newline="") as ranking:
        rows = list(csv.DictReader(ranking))
    with sqlite3.connect(directory / "run.sqlite3") as db:
        used = {
            row[0]: row[1]
            for row in db.execute(
                "SELECT assigned_worker,count(*) FROM batches GROUP BY assigned_worker"
            )
        }
        binaries = [
            dict(zip(("version", "sha256", "platform"), row))
            for row in db.execute(
                "SELECT DISTINCT executable_version,executable_sha256,platform FROM attempts WHERE executable_version IS NOT NULL"
            )
        ]
        batch_sizes = [
            row[0]
            for row in db.execute(
                "SELECT count(*) FROM attempts GROUP BY batch ORDER BY batch"
            )
        ]
    return {
        "case": name,
        "policy": policy,
        "pool": pool,
        "worker_names": workers,
        "trial": trial,
        "summary": summary,
        "binaries": binaries,
        "batches_by_worker": used,
        "batch_sizes": batch_sizes,
        "payload_sent_bytes": after["network_bytes_sent"]
        - before["network_bytes_sent"],
        "payload_received_bytes": after["network_bytes_received"]
        - before["network_bytes_received"],
        "ranked_results": [
            {
                key: row[key]
                for key in (
                    "id",
                    "seed",
                    "sha256",
                    "vina_kcal_mol",
                    "pose_sha256",
                    "worker",
                )
            }
            for row in rows
        ],
    }


def case_value(value):
    fields = value.split(":", 3)
    if len(fields) < 3 or fields[1] not in {"static", "adaptive", "locality"}:
        raise argparse.ArgumentTypeError(
            "case format is NAME:POLICY:POOL[:WORKER,WORKER]"
        )
    if not all(fields[0]) or "/" in fields[0] or fields[0] in {".", ".."}:
        raise argparse.ArgumentTypeError("invalid case name")
    workers = fields[3].split(",") if len(fields) == 4 else []
    if fields[1] == "locality" and workers:
        raise argparse.ArgumentTypeError(
            "locality cases select workers through their pool label"
        )
    return fields[0], fields[1], fields[2], workers


def run(args):
    require(1 <= args.repeats <= 20, "repeats must be in [1,20]")
    require(
        len({case[0] for case in args.case}) == len(args.case),
        "case names must be unique",
    )
    args.output.mkdir(parents=True, exist_ok=False)
    mesh = Mesh(args.mesh, args.controller)
    snapshot = mesh.nodes()
    receptor_hash = json.loads((args.dataset / "manifest.json").read_text())[
        "receptor"
    ]["sha256"]
    workers = [
        {
            "id": node["id"],
            "name": node["name"],
            "os": node["capabilities"]["os"],
            "arch": node["capabilities"]["arch"],
            "capacity": node["capabilities"]["capacity"],
            "receptor_cached_at_start": receptor_hash
            in {
                artifact["digest"]
                for artifact in (node["capabilities"]["cache"] or {}).get(
                    "artifacts", []
                )
            },
        }
        for node in snapshot
        if node["online"] and node["capabilities"]
    ]
    metadata = {
        "schema": 1,
        "operator": platform.uname()._asdict(),
        "workers": workers,
        "dataset_sha256": digest(args.dataset / "manifest.json"),
        "receptor_sha256": receptor_hash,
        "revision": subprocess.check_output(
            ["git", "rev-parse", "HEAD"], text=True
        ).strip(),
        "parameters": {
            "cpus": args.cpus,
            "memory_mib": args.memory_mib,
            "initial_batch": args.initial_batch,
            "max_batch": args.max_batch,
            "target_seconds": args.target_seconds,
            "poll": args.poll,
        },
        "trials": [],
    }
    reference = None
    for trial in range(args.repeats):
        offset = trial % len(args.case)
        ordered = args.case[offset:] + args.case[:offset]
        for name, policy, pool, selections in ordered:
            result = run_case(args, name, policy, pool, selections, trial + 1)
            rows = result["ranked_results"]
            scored = {
                r["id"]: (r["seed"], r["sha256"], float(r["vina_kcal_mol"]))
                for r in rows
            }
            if reference is None:
                reference = scored
            require(scored.keys() == reference.keys(), "trial changed the ligand panel")
            require(
                all(value[:2] == reference[key][:2] for key, value in scored.items()),
                "trial changed provenance",
            )
            result["maximum_abs_affinity_delta_kcal_mol"] = max(
                abs(value[2] - reference[key][2]) for key, value in scored.items()
            )
            metadata["trials"].append(result)
            atomic_bytes(args.output / "measurements.json", encoded(metadata))
            print(
                name,
                trial + 1,
                round(result["summary"]["ligands_per_second"], 3),
                flush=True,
            )
    metadata["median_ligands_per_second"] = {
        name: statistics.median(
            trial["summary"]["ligands_per_second"]
            for trial in metadata["trials"]
            if trial["case"] == name
        )
        for name, _, _, _ in args.case
    }
    atomic_bytes(args.output / "measurements.json", encoded(metadata))
    return metadata


def parser():
    command = argparse.ArgumentParser(description=__doc__)
    command.add_argument("dataset", type=Path)
    command.add_argument("--output", type=Path, required=True)
    command.add_argument("--case", action="append", type=case_value, required=True)
    command.add_argument("--runner", required=True)
    command.add_argument("--mesh", default="mesh")
    command.add_argument(
        "--controller",
        default=os.environ.get("MESH_CONTROLLER", "http://127.0.0.1:50051"),
    )
    command.add_argument("--repeats", type=int, default=3)
    command.add_argument("--cpus", type=int, default=1)
    command.add_argument("--memory-mib", type=int, default=256)
    command.add_argument("--initial-batch", type=int, default=1)
    command.add_argument("--max-batch", type=int, default=8)
    command.add_argument("--target-seconds", type=float, default=3)
    command.add_argument("--poll", type=float, default=0.15)
    command.add_argument("--deadline", type=float, default=3600)
    return command


if __name__ == "__main__":
    print(json.dumps(run(parser().parse_args())["median_ligands_per_second"], indent=2))
