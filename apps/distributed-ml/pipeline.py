#!/usr/bin/env python3
"""Prepare UCI optical digits and run reproducible independent Mesh ML jobs."""

import argparse
import fcntl
import hashlib
import io
import itertools
import json
import multiprocessing
import os
import subprocess
import time
import uuid
import zipfile
from concurrent.futures import ProcessPoolExecutor
from contextlib import ExitStack
from pathlib import Path
from urllib.request import urlopen

import numpy as np
from ml_worker import (
    infer,
    preprocess,
    require,
    scores,
    sha,
    shard_data,
    train,
    write_json,
)

URL = "https://archive.ics.uci.edu/static/public/80/optical+recognition+of+handwritten+digits.zip"
ARCHIVE_SHA = "sha256:0d7b054fea010270e9b3f06411c654c5e59547732ad626381980baffe0a23fb0"


def fetch(root):
    require(not root.exists(), "choose a new dataset directory")
    with urlopen(URL, timeout=30) as response:
        payload = response.read(3 * 1024**2)
    require(
        "sha256:" + hashlib.sha256(payload).hexdigest() == ARCHIVE_SHA,
        "unexpected UCI archive digest",
    )
    root.mkdir(parents=True, exist_ok=False)
    archive = root / "source.zip"
    archive.write_bytes(payload)
    with zipfile.ZipFile(io.BytesIO(payload)) as z:
        raw = {
            name: np.loadtxt(
                io.BytesIO(z.read(f"optdigits.{source}")), delimiter=",", dtype=np.int16
            )
            for name, source in (("train", "tra"), ("test", "tes"))
        }
    require(
        raw["train"].shape == (3823, 65) and raw["test"].shape == (1797, 65),
        "unexpected UCI dataset",
    )
    rng = np.random.default_rng(9812)
    labels = raw["train"][:, -1]
    validation = np.sort(
        np.concatenate(
            [
                rng.permutation(np.flatnonzero(labels == label))[
                    : round((labels == label).sum() * 0.2)
                ]
                for label in range(10)
            ]
        )
    )
    splits = {
        "train": (raw["train"], np.setdiff1d(np.arange(len(labels)), validation)),
        "valid": (raw["train"], validation),
        "test": (raw["test"], np.arange(len(raw["test"]))),
    }
    manifest = {
        "source": URL,
        "sha256": sha(archive),
        "validation_seed": 9812,
        "splits": {},
    }
    for split, (rows, ids) in splits.items():
        files = []
        for index, start in enumerate(range(0, len(ids), 512)):
            part = ids[start : start + 512]
            file = root / f"{split}-{index:02}.npz"
            np.savez(file, ids=part, pixels=rows[part, :64], labels=rows[part, -1])
            files.append({"name": file.name, "sha256": sha(file), "count": len(part)})
        manifest["splits"][split] = files
    write_json(root / "manifest.json", manifest)
    return manifest


class Mesh:
    def __init__(self, binary, controller):
        self.binary = binary
        self.controller = controller
        self.uploaded = {}

    def call(self, *args, cmd=()):
        argv = [self.binary, *map(str, args), "--controller", self.controller]
        if cmd:
            argv += ["--", *map(str, cmd)]
        result = subprocess.run(
            argv, capture_output=True, text=True, timeout=180, check=False
        )
        if result.returncode:
            raise RuntimeError(result.stderr.strip()[-3000:])
        return json.loads(result.stdout)

    def put(self, path):
        if path not in self.uploaded:
            self.uploaded[path] = self.call("artifact", "put", path)["digest"]
        return self.uploaded[path]

    def get(self, digest, destination):
        if not destination.exists() or sha(destination) != digest:
            self.call("artifact", "get", digest, "--output", destination)
        require(sha(destination) == digest, "downloaded artifact digest mismatch")


class Pipeline:
    def __init__(self, args, manifest, executor):
        self.args = args
        self.executor = executor
        self.root = args.output
        self.mesh = None if args.policy == "local" else Mesh(args.mesh, args.controller)
        self.path = self.root / "jobs.json"
        contract = {
            "manifest_sha256": sha(args.dataset / "manifest.json"),
            "controller": args.controller if self.mesh else None,
            "policy": args.policy,
            "pool": args.pool,
            "parallel": args.parallel,
            "cpus": args.cpus,
            "runner": args.runner,
            "epochs": args.epochs,
            "metal_trial": args.metal_trial,
            "workers": args.workers,
            "runner_sha256": sha(Path(__file__).with_name("ml_worker.py")),
        }
        if self.path.exists():
            self.state = json.loads(self.path.read_bytes())
            require(
                self.state["contract"] == contract,
                "reuse the original pipeline arguments to resume",
            )
        else:
            self.state = {"contract": contract, "run": uuid.uuid4().hex, "jobs": {}}
            write_json(self.path, self.state)
        for records in manifest["splits"].values():
            for record in records:
                require(
                    sha(args.dataset / record["name"]) == record["sha256"],
                    "dataset shard changed",
                )

    def execute(self, operation, jobs, outputs):
        if self.executor:
            futures = [
                self.executor.submit(local_task, operation, inputs, out, self.args.cpus)
                for _, inputs, out, _ in jobs
            ]
            for future in futures:
                future.result()
            return
        mesh = self.mesh
        results = self.state["jobs"]
        waiting = []
        active = []
        for ordinal, (name, inputs, out, extra_label) in enumerate(jobs):
            identifier = f"{operation}-{name}"
            if identifier in results:
                active.append((identifier, results[identifier], out))
            else:
                waiting.append((identifier, inputs, out, extra_label, ordinal))
        limit = time.monotonic() + 900
        while waiting or active:
            require(
                time.monotonic() < limit,
                "job deadline reached; resume the same run directory",
            )
            pending = []
            for name, submitted, destinations in active:
                job = mesh.call("inspect", submitted["id"])
                require(
                    job["submitted_at_ms"] == submitted["submitted_at_ms"]
                    and job["task"] == submitted["task"],
                    "job identity differs from ledger",
                )
                if job["state"] not in {"succeeded", "failed", "lost", "cancelled"}:
                    pending.append((name, submitted, destinations))
                    continue
                require(
                    job["state"] == "succeeded",
                    f"{name}: {job['state']} {job['reason']} {job['result']} {mesh.call('logs', submitted['id']) if job['state'] == 'failed' else ''}",
                )
                artifacts = {
                    item["path"]: item["artifact"]["digest"] for item in job["outputs"]
                }
                for raw, target in zip(outputs, destinations):
                    mesh.get(artifacts[raw], target)
            active = pending
            while waiting and len(active) < self.args.parallel:
                name, inputs, destinations, extra, index = waiting.pop(0)
                labels = [self.args.pool]
                if extra:
                    labels.append(extra)
                elif self.args.policy == "static":
                    labels.append(self.args.workers[index % len(self.args.workers)])
                paths = ",".join(
                    f"{mesh.put(path)}={target}" for target, path in inputs.items()
                )
                key = uuid.uuid5(uuid.UUID(self.state["run"]), name).hex
                gpu = ("--gpu", "1", "--backend", "metal") if extra else ()
                submitted = mesh.call(
                    "submit",
                    "--any-platform",
                    "--requires",
                    "mesh-ml-worker",
                    "--labels",
                    ",".join(labels),
                    "--cpus",
                    self.args.cpus,
                    "--mem",
                    "768M",
                    *gpu,
                    "--attempts",
                    "2",
                    "--retry-worker-errors",
                    "--request-id",
                    key,
                    "--input",
                    paths,
                    "--output",
                    ",".join(outputs),
                    cmd=(self.args.runner, operation),
                )
                results[name] = submitted
                write_json(self.path, self.state)
                active.append((name, submitted, destinations))
            if active:
                time.sleep(0.15)


def local_task(operation, inputs, out, threads):
    if operation == "preprocess":
        preprocess(inputs["input.npz"], out[0])
    elif operation == "train":
        train(
            inputs["training.npz"],
            json.loads(inputs["trial.json"].read_text()),
            *out,
            threads,
        )
    else:
        infer(inputs["features.npz"], inputs["models"], out[0])


def assemble(files, names):
    arrays = [shard_data(path, names) for path in files]
    combined = tuple(np.concatenate(column) for column in zip(*arrays))
    ids = combined[0]
    require(len(ids) == len(np.unique(ids)), "duplicate records")
    return tuple(a[np.argsort(ids)] for a in combined)


def run(args):
    require(
        1 <= args.parallel <= 32 and 1 <= args.cpus <= 64 and 1 <= args.epochs <= 300,
        "invalid execution bounds",
    )
    require(args.policy != "static" or args.workers, "static requires worker labels")
    require(
        args.policy == "local" or Path(args.runner).is_absolute(),
        "provide the absolute worker runner",
    )
    root = args.output
    root.mkdir(parents=True, exist_ok=True)
    with ExitStack() as stack:
        lock = stack.enter_context((root / ".lock").open("ab"))
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        executor = None
        if args.policy == "local":
            executor = stack.enter_context(
                ProcessPoolExecutor(
                    max_workers=args.parallel,
                    mp_context=multiprocessing.get_context("spawn"),
                )
            )
        return run_locked(args, root, executor)


def run_locked(args, root, executor):
    dataset = json.loads((args.dataset / "manifest.json").read_bytes())
    pipeline = Pipeline(args, dataset, executor)
    timings = {}
    train_data = {}
    preprocess_jobs = []
    features = {}
    for split, specs in dataset["splits"].items():
        dest = []
        for record in specs:
            original = args.dataset / record["name"]
            target = root / f"features-{record['name']}"
            dest.append(target)
            preprocess_jobs.append(
                (original.stem, {"input.npz": original}, [target], None)
            )
        features[split] = dest
    started = time.monotonic()
    pipeline.execute("preprocess", preprocess_jobs, ["features.npz"])
    timings["preprocess_seconds"] = time.monotonic() - started
    identities = {}
    for split, files in features.items():
        ids, x, y = assemble(files, ("ids", "x", "labels"))
        identities[split] = ids
        train_data[f"{split}_x"] = x
        train_data[f"{split}_y"] = y
    require(
        not np.intersect1d(identities["train"], identities["valid"]).size,
        "validation overlaps training",
    )
    full = root / "training.npz"
    np.savez(full, **{k: v for k, v in train_data.items() if not k.startswith("test_")})
    np.savez(root / "prepared.npz", **train_data)
    plans = [
        {
            "width": width,
            "rate": rate,
            "seed": 91,
            "batch": 128,
            "epochs": args.epochs,
            "backend": "torch-cpu",
        }
        for width, rate in itertools.product((64, 128), (0.03, 0.08, 0.18, 0.35))
    ]
    if args.metal_trial:
        plans.append({**plans[5], "backend": args.metal_trial})
    jobs = []
    for i, trial in enumerate(plans):
        name = f"trial-{i:02}"
        trial_file = root / f"{name}.json"
        write_json(trial_file, trial)
        jobs.append(
            (
                name,
                {"training.npz": full, "trial.json": trial_file},
                [root / f"{name}.npz", root / f"{name}-metrics.json"],
                trial["backend"] if trial["backend"] != "torch-cpu" else None,
            )
        )
    before = (
        pipeline.mesh.call("artifact", "inventory")["metrics"]
        if pipeline.mesh
        else None
    )
    started = time.monotonic()
    pipeline.execute("train", jobs, ["weights.npz", "metrics.json"])
    timings["hpo_seconds"] = time.monotonic() - started
    after = (
        pipeline.mesh.call("artifact", "inventory")["metrics"]
        if pipeline.mesh
        else None
    )
    records = []
    for name, _, files, _ in jobs:
        record = json.loads(files[1].read_bytes())
        require(
            record["model_sha256"] == sha(files[0])
            and record["dataset_sha256"] == sha(full),
            "training provenance mismatch",
        )
        records.append({**record, "id": name})
    ranked = sorted(
        records,
        key=lambda r: (
            -r["validation"]["accuracy"],
            r["validation"]["cross_entropy"],
            r["id"],
        ),
    )
    models = root / "models"
    models.mkdir(exist_ok=True)
    import shutil

    expected_models = {record["id"] + ".npz" for record in ranked[:3]}
    require(
        all(file.name in expected_models for file in models.iterdir()),
        "unexpected model in the ensemble directory",
    )
    for record in ranked[:3]:
        shutil.copyfile(root / f"{record['id']}.npz", models / f"{record['id']}.npz")
    started = time.monotonic()
    prediction_files = [root / f"predictions-{file.name}" for file in features["test"]]
    pipeline.execute(
        "infer",
        [
            (file.stem, {"features.npz": file, "models": models}, [out], None)
            for file, out in zip(features["test"], prediction_files)
        ],
        ["predictions.npz"],
    )
    timings["inference_seconds"] = time.monotonic() - started
    ids, labels, probability = assemble(
        prediction_files, ("ids", "labels", "probabilities")
    )
    require(
        np.array_equal(ids, identities["test"])
        and np.array_equal(labels, train_data["test_y"]),
        "test shard records changed",
    )
    member_order = sorted(record["id"] for record in ranked[:3])
    best = member_order.index(ranked[0]["id"])
    member_shards = [shard_data(path, ("ids", "members")) for path in prediction_files]
    member_ids = np.concatenate([part[0] for part in member_shards])
    singles = np.concatenate([part[1][best] for part in member_shards])[
        np.argsort(member_ids)
    ]
    result = {
        "policy": args.policy,
        "timings": timings,
        "trials": ranked,
        "trials_per_second": len(records) / timings["hpo_seconds"],
        "tested_ids": len(ids),
        "test_best": scores(singles, labels),
        "test_ensemble": scores(probability, labels),
        "ensemble": member_order,
        "parallel": args.parallel,
        "cpus_per_job": args.cpus,
        "prepared_sha256": sha(root / "prepared.npz"),
        "artifact_payload_bytes": None
        if not before
        else {
            key: after[key] - before[key]
            for key in ("network_bytes_sent", "network_bytes_received")
        },
    }
    write_json(root / "summary.json", result)
    return result


def run_args(parser):
    parser.add_argument("dataset", type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--mesh", default="mesh")
    parser.add_argument(
        "--controller",
        default=os.environ.get("MESH_CONTROLLER", "http://127.0.0.1:50051"),
    )
    parser.add_argument("--runner", default="mesh-ml-worker")
    parser.add_argument("--pool", default="ml")
    parser.add_argument("--workers", nargs="*", default=[])
    parser.add_argument("--policy", choices=("local", "static", "mesh"), default="mesh")
    parser.add_argument("--parallel", type=int, default=4)
    parser.add_argument("--cpus", type=int, default=1)
    parser.add_argument("--epochs", type=int, default=20)
    parser.add_argument("--metal-trial", choices=("mlx", "torch-mps"))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("fetch").add_argument("output", type=Path)
    run_args(sub.add_parser("run"))
    args = parser.parse_args()
    print(
        json.dumps(
            fetch(args.output) if args.command == "fetch" else run(args), indent=2
        )
    )


if __name__ == "__main__":
    main()
