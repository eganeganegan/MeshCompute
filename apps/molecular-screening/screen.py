#!/usr/bin/env python3
"""Prepare and resume distributed AutoDock Vina screens through the MeshCompute CLI."""

import argparse
import csv
import fcntl
import importlib.metadata
import json
import math
import os
import shutil
import sqlite3
import subprocess
import tempfile
import time
import uuid
from pathlib import Path

from screen_worker import (
    DIGEST,
    IDENTIFIER,
    MAX_BATCH,
    MAX_POSE_BYTES,
    atomic_bytes,
    configuration,
    digest,
    digest_bytes,
    encoded,
    ligand_seed,
    load_json,
    pose_scores,
    require,
    structure,
)

TERMINAL = {"succeeded", "failed", "lost", "cancelled"}
HOSTS = {("macos", "aarch64"), ("macos", "arm64"), ("linux", "x86_64")}
SCHEMA = """
CREATE TABLE IF NOT EXISTS run (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS ligands (
    id TEXT PRIMARY KEY, sha256 TEXT NOT NULL, seed INTEGER NOT NULL, class TEXT,
    state TEXT NOT NULL DEFAULT 'pending', attempts INTEGER NOT NULL DEFAULT 0,
    score REAL, best_model INTEGER, pose_sha256 TEXT, worker TEXT, job INTEGER, error TEXT
);
CREATE TABLE IF NOT EXISTS batches (
    id INTEGER PRIMARY KEY, state TEXT NOT NULL DEFAULT 'pending',
    request_id TEXT NOT NULL UNIQUE, worker TEXT, label TEXT,
    payload TEXT NOT NULL, input_digest TEXT, submitted_ms INTEGER, job INTEGER, started REAL,
    assigned_worker TEXT, runtime_attempt INTEGER, result_digest TEXT,
    cache_hits INTEGER, cache_misses INTEGER, staging_ms INTEGER, error TEXT
);
CREATE TABLE IF NOT EXISTS attempts (
    batch INTEGER NOT NULL REFERENCES batches(id), ligand TEXT NOT NULL REFERENCES ligands(id),
    state TEXT NOT NULL DEFAULT 'pending', duration_ms INTEGER, error TEXT,
    executable_version TEXT, executable_sha256 TEXT, platform TEXT, pose_sha256 TEXT,
    PRIMARY KEY (batch, ligand)
);
CREATE INDEX IF NOT EXISTS ligand_queue ON ligands(state, attempts, id);
CREATE INDEX IF NOT EXISTS batch_queue ON batches(state, id);
"""


def prepare_structure(source, work, *, ligand):
    source_hash = digest(source)
    if source.suffix.lower() == ".pdbqt":
        return structure(source, ligand=ligand), {
            "method": "preprepared-pdbqt",
            "sha256": source_hash,
        }
    if ligand:
        require(
            source.suffix.lower() == ".sdf",
            "ligands must be individual SDF or PDBQT files",
        )
        from rdkit import Chem

        molecules = Chem.SDMolSupplier(str(source), removeHs=False)
        require(
            len(molecules) == 1 and molecules[0] is not None,
            f"expected one valid SDF record in {source}",
        )
        explicit = work / "source-h.sdf"
        molecule = molecules[0]
        require(
            molecule.GetNumConformers() and molecule.GetConformer().Is3D(),
            f"ligand lacks a 3D conformer: {source}",
        )
        with Chem.SDWriter(str(explicit)) as output:
            output.write(Chem.AddHs(molecule, addCoords=True))
        argv = [
            "mk_prepare_ligand.py",
            "-i",
            str(explicit),
            "-o",
            str(work / "prepared.pdbqt"),
        ]
    else:
        require(
            source.suffix.lower() == ".pdb",
            "receptor must be hydrogen-prepared PDB or rigid PDBQT",
        )
        argv = [
            "mk_prepare_receptor.py",
            "--read_pdb",
            str(source),
            "-o",
            str(work / "prepared"),
            "-p",
        ]
    result = subprocess.run(
        argv, capture_output=True, text=True, timeout=120, check=False
    )
    require(
        result.returncode == 0, f"Meeko failed on {source}: {result.stderr[-2000:]}"
    )
    destination = work / "prepared.pdbqt"
    contents = structure(destination, ligand=ligand)
    destination.unlink()
    return contents, {
        "method": "meeko",
        "sha256": source_hash,
        "meeko": importlib.metadata.version("meeko"),
        "rdkit": importlib.metadata.version("rdkit"),
    }


def prepare(args):
    options = configuration(load_json(args.config))
    sources = sorted(
        path
        for path in args.ligands.iterdir()
        if path.suffix.lower() in {".sdf", ".pdbqt"}
    )
    require(sources, "ligand directory contains no SDF or PDBQT files")
    ids = [path.stem for path in sources]
    require(
        all(IDENTIFIER.fullmatch(name) for name in ids)
        and len({name.lower() for name in ids}) == len(ids),
        "ligand IDs must be portable and unique, including case-insensitive filesystems",
    )
    labels = load_json(args.labels) if args.labels else {}
    require(
        isinstance(labels, dict)
        and set(labels) <= set(ids)
        and all(value in ("active", "decoy") for value in labels.values()),
        "invalid active/decoy labels",
    )
    require(
        not args.output.exists(), f"prepared dataset already exists at {args.output}"
    )
    with tempfile.TemporaryDirectory(dir=args.output.parent) as temporary:
        work = Path(temporary)
        bundle = work / "dataset"
        (bundle / "ligands").mkdir(parents=True)
        receptor, preparation = prepare_structure(args.receptor, work, ligand=False)
        (bundle / "receptor.pdbqt").write_bytes(receptor)
        entries = []
        for path in sources:
            contents, provenance = prepare_structure(path, work, ligand=True)
            (bundle / "ligands" / f"{path.stem}.pdbqt").write_bytes(contents)
            entries.append(
                {
                    "id": path.stem,
                    "sha256": digest_bytes(contents),
                    "class": labels.get(path.stem),
                    "preparation": provenance,
                }
            )
        manifest = {
            "schema": 1,
            "scoring": "vina",
            "options": options,
            "dataset_source": load_json(args.source_record)
            if args.source_record
            else None,
            "receptor": {"sha256": digest_bytes(receptor), "preparation": preparation},
            "ligands": entries,
        }
        (bundle / "manifest.json").write_bytes(encoded(manifest))
        bundle.rename(args.output)
    return {
        "prepared": str(args.output),
        "ligands": len(entries),
        "sha256": digest(args.output / "manifest.json"),
    }


class Mesh:
    def __init__(self, executable, controller):
        self.executable = executable
        self.controller = controller

    def call(self, *arguments, timeout=45):
        result = subprocess.run(
            [self.executable, *map(str, arguments), "--controller", self.controller],
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )
        if result.returncode:
            raise RuntimeError(
                f"mesh {arguments[0]} failed: {result.stderr.strip()[-3000:]}"
            )
        return json.loads(result.stdout)

    def put(self, path):
        return self.call("artifact", "put", path, timeout=300)["digest"]

    def get(self, descriptor, destination):
        key = descriptor["digest"]
        require(DIGEST.fullmatch(key), "malformed remote artifact digest")
        if destination.is_file() and digest(destination) == key:
            return
        self.call("artifact", "get", key, "--output", destination, timeout=300)
        require(
            digest(destination) == key, "downloaded artifact differs from job record"
        )

    def submit(self, options, *argv):
        # The mesh CLI treats every argument following -- as part of the executable argv.
        result = subprocess.run(
            [
                self.executable,
                "submit",
                "--controller",
                self.controller,
                *options,
                "--",
                *argv,
            ],
            capture_output=True,
            text=True,
            timeout=45,
            check=False,
        )
        if result.returncode:
            raise RuntimeError(f"mesh submit failed: {result.stderr.strip()[-3000:]}")
        return json.loads(result.stdout)

    def nodes(self):
        workers = []
        cursor = []
        while True:
            page = self.call("nodes", "--limit", 100, *cursor)
            workers.extend(page)
            if len(page) < 100:
                return workers
            cursor = ["--after", page[-1]["id"]]


def discover(mesh, args):
    result = {}
    for node in mesh.nodes():
        if not node["online"] or node["mode"] != "enabled":
            continue
        worker = node["capabilities"]
        if not worker or not worker["capacity"]:
            continue
        capacity = worker["capacity"]
        labels = set(capacity["labels"])
        if args.pool not in labels or not {"mesh-screen-worker", "vina"}.issubset(
            capacity["executables"]
        ):
            continue
        if args.workers and node["name"] not in args.workers:
            continue
        require(
            (worker["os"], worker["arch"]) in HOSTS,
            f"unsupported worker in pool: {node['name']}",
        )
        slots = min(capacity["max_concurrency"], capacity["cpu_slots"] // args.cpus)
        if not slots or capacity["memory_bytes"] < args.memory_mib * 1024 * 1024:
            continue
        name = node["name"]
        require(name not in result, f"duplicate worker name {name}")
        if args.policy != "locality":
            require(
                name in labels and IDENTIFIER.fullmatch(name),
                f"worker {name} must have its own label",
            )
        result[name] = {"id": node["id"], "slots": slots, "worker": node}
    return result


def batch_size(args, seconds_per_ligand, remaining, slots):
    if args.policy == "static":
        return min(remaining, args.initial_batch)
    estimate = (
        args.initial_batch
        if seconds_per_ligand is None
        else max(1, round(args.target_seconds / seconds_per_ligand))
    )
    return min(estimate, args.max_batch, math.ceil(remaining / max(1, slots)))


def initialize(db, args, manifest, manifest_hash, runner_hash):
    policy = {
        "policy": args.policy,
        "pool": args.pool,
        "workers": sorted(args.workers),
        "runner": args.runner,
        "cpus": args.cpus,
        "memory_mib": args.memory_mib,
        "initial_batch": args.initial_batch,
        "max_batch": args.max_batch,
        "target_seconds": args.target_seconds,
        "attempts": args.attempts,
        "queue_timeout": args.queue_timeout,
        "max_inflight": args.max_inflight,
    }
    key = json.dumps(
        [args.controller, manifest_hash, runner_hash, policy], sort_keys=True
    )
    db.executescript(SCHEMA)
    existing = db.execute("SELECT value FROM run WHERE key='contract'").fetchone()
    if existing:
        require(
            existing["value"] == key,
            "run contract changed; use the original arguments and prepared dataset",
        )
        return
    with db:
        db.executemany(
            "INSERT INTO run VALUES (?, ?)",
            [
                ("contract", key),
                ("id", uuid.uuid4().hex),
                ("started", str(time.time())),
                ("manifest", encoded(manifest).decode()),
            ],
        )
        db.executemany(
            "INSERT INTO ligands (id, sha256, seed, class) VALUES (?,?,?,?)",
            [
                (
                    ligand["id"],
                    ligand["sha256"],
                    ligand_seed(
                        manifest["options"],
                        manifest["receptor"]["sha256"],
                        ligand["id"],
                        ligand["sha256"],
                    ),
                    ligand["class"],
                )
                for ligand in manifest["ligands"]
            ],
        )


def reserve(db, args, options, receptor_hash, runner_hash, workers):
    pending = db.execute(
        "SELECT count(*) FROM ligands WHERE state='pending'"
    ).fetchone()[0]
    if not pending or not workers:
        return False
    in_flight = list(
        db.execute("SELECT worker FROM batches WHERE state IN ('pending', 'active')")
    )
    if len(in_flight) >= min(
        args.max_inflight, sum(w["slots"] for w in workers.values())
    ):
        return False
    count = db.execute("SELECT coalesce(max(id),0) FROM batches").fetchone()[0]
    run_id = db.execute("SELECT value FROM run WHERE key='id'").fetchone()[0]
    slots = sum(w["slots"] for w in workers.values())
    name = None
    label = args.pool
    if args.policy == "static":
        name = sorted(workers)[count % len(workers)]
        if sum(row["worker"] == name for row in in_flight) >= workers[name]["slots"]:
            return False
        label = name
    elif args.policy == "adaptive":
        free = [
            name
            for name in workers
            if sum(row["worker"] == name for row in in_flight) < workers[name]["slots"]
        ]
        if not free:
            return False
        name = min(
            free,
            key=lambda name: (
                sum(row["worker"] == name for row in in_flight)
                / workers[name]["slots"],
                name,
            ),
        )
        label = name
    if name and label != args.pool:
        label = f"{args.pool},{label}"
    constraint = " AND b.assigned_worker=?" if name else ""
    observation = db.execute(
        """SELECT avg(a.duration_ms / 1000.0) FROM attempts a
           JOIN batches b ON b.id=a.batch WHERE a.state IN ('succeeded','failed') AND a.duration_ms > 0
           AND a.batch IN (SELECT id FROM batches WHERE state='done' ORDER BY id DESC LIMIT 32)"""
        + constraint,
        (workers[name]["id"],) if name else (),
    ).fetchone()[0]
    limit = batch_size(args, observation, pending, slots)
    members = [
        dict(row)
        for row in db.execute(
            "SELECT id,sha256 FROM ligands WHERE state='pending' ORDER BY attempts,id LIMIT ?",
            (limit,),
        )
    ]
    batch = count + 1
    payload = {
        "schema": 1,
        "batch": batch,
        "cpus": args.cpus,
        "options": options,
        "runner_sha256": runner_hash,
        "receptor_sha256": receptor_hash,
        "ligands": members,
    }
    request_id = digest_bytes(encoded([run_id, batch]))[7:39]
    with db:
        db.execute(
            "INSERT INTO batches (id,request_id,worker,label,payload) VALUES (?,?,?,?,?)",
            (batch, request_id, name, label, encoded(payload).decode()),
        )
        db.executemany(
            "INSERT INTO attempts (batch,ligand) VALUES (?,?)",
            [(batch, m["id"]) for m in members],
        )
        db.executemany(
            "UPDATE ligands SET state='active', attempts=attempts+1 WHERE id=?",
            [(member["id"],) for member in members],
        )
    return True


def submit_pending(db, mesh, args, receptor_digest):
    for row in list(
        db.execute("SELECT * FROM batches WHERE state='pending' ORDER BY id")
    ):
        payload = json.loads(row["payload"])
        batch_digest = row["input_digest"]
        if not batch_digest:
            with tempfile.TemporaryDirectory(dir=args.run_dir) as scratch:
                directory = Path(scratch)
                (directory / "batch.json").write_bytes(encoded(payload))
                for member in payload["ligands"]:
                    name = member["id"] + ".pdbqt"
                    source = args.dataset / "ligands" / name
                    require(
                        digest(source) == member["sha256"],
                        f"prepared ligand changed: {name}",
                    )
                    shutil.copyfile(source, directory / name)
                batch_digest = mesh.put(directory)
            with db:
                db.execute(
                    "UPDATE batches SET input_digest=? WHERE id=?",
                    (batch_digest, row["id"]),
                )
        submitted = mesh.submit(
            [
                "--any-platform",
                "--requires",
                "mesh-screen-worker,vina",
                "--labels",
                row["label"],
                "--cpus",
                str(args.cpus),
                "--mem",
                f"{args.memory_mib}M",
                "--attempts",
                "2",
                "--retry-worker-errors",
                "--request-id",
                row["request_id"],
                "--input",
                f"{receptor_digest}=receptor.pdbqt,{batch_digest}=batch",
                "--output",
                "results.json",
            ],
            args.runner,
        )
        with db:
            db.execute(
                "UPDATE batches SET state='active', job=?, submitted_ms=?, started=? WHERE id=?",
                (submitted["id"], submitted["submitted_at_ms"], time.time(), row["id"]),
            )


def read_records(mesh, args, row, job, payload):
    outputs = {output["path"]: output["artifact"] for output in job["outputs"]}
    descriptor = outputs["results.json"]
    path = args.run_dir / "batches" / f"{row['id']}.json"
    mesh.get(descriptor, path)
    document = load_json(path, MAX_BATCH * MAX_POSE_BYTES * 2)
    identity = document["worker"]
    require(
        document["schema"] == 1
        and document["batch"] == row["id"]
        and document["cpus"] == args.cpus
        and identity["runner_sha256"] == payload["runner_sha256"]
        and identity["version"] == payload["options"]["vina_version"]
        and DIGEST.fullmatch(identity["executable_sha256"]),
        "worker results differ from batch contract",
    )
    expected = {member["id"]: member["sha256"] for member in payload["ligands"]}
    verified = {}
    for record in document["records"]:
        name = record["id"]
        require(
            name in expected and name not in verified,
            "unexpected or repeated ligand result",
        )
        require(
            record["input_sha256"] == expected[name]
            and record["seed"]
            == ligand_seed(
                payload["options"], payload["receptor_sha256"], name, expected[name]
            ),
            "ligand result provenance mismatch",
        )
        require(
            type(record["duration_ms"]) is int and record["duration_ms"] >= 0,
            "invalid docking duration",
        )
        if record["state"] == "succeeded":
            contents = record["pdbqt"].encode("ascii")
            require(
                digest_bytes(contents) == record["pose_sha256"]
                and pose_scores(record["pdbqt"]) == record["poses"],
                "ligand result pose verification failed",
            )
        else:
            require(
                record["state"] == "failed" and isinstance(record["error"], str),
                "invalid ligand result state",
            )
        verified[name] = record
    require(verified.keys() == expected.keys(), "batch left out ligand records")
    return verified, identity, descriptor["digest"]


def reconcile(db, mesh, args):
    for row in list(
        db.execute("SELECT * FROM batches WHERE state='active' ORDER BY id")
    ):
        job = mesh.call("inspect", row["job"])
        inputs = {
            item["path"]: item["artifact"]["digest"] for item in job["task"]["inputs"]
        }
        require(
            job["submitted_at_ms"] == row["submitted_ms"]
            and inputs.get("batch") == row["input_digest"]
            and job["task"]["argv"] == [args.runner],
            "job identity differs from local run",
        )
        if job["state"] not in TERMINAL:
            if (
                job["state"] == "queued"
                and time.time() - row["started"] > args.queue_timeout
            ):
                mesh.call("cancel", row["job"])
            continue
        payload = json.loads(row["payload"])
        records, identity, result_digest = {}, {}, None
        metrics = {}
        failure = job["reason"] or (job["result"] or {}).get("error") or job["state"]
        if job["state"] == "succeeded":
            records, identity, result_digest = read_records(
                mesh, args, row, job, payload
            )
            if job.get("execution_metadata"):
                path = args.run_dir / "batches" / f"{row['id']}.runtime.json"
                mesh.get(job["execution_metadata"], path)
                metrics = load_json(path)
        with db:
            for member in payload["ligands"]:
                name = member["id"]
                item = records.get(
                    name,
                    {"state": "failed", "error": f"Mesh job {row['job']}: {failure}"},
                )
                error = item.get("error")
                db.execute(
                    """UPDATE attempts SET state=?,duration_ms=?,error=?,executable_version=?,
                       executable_sha256=?,platform=?,pose_sha256=? WHERE batch=? AND ligand=?""",
                    (
                        item["state"],
                        item.get("duration_ms"),
                        error,
                        identity.get("version"),
                        identity.get("executable_sha256"),
                        json.dumps(identity.get("platform")),
                        item.get("pose_sha256"),
                        row["id"],
                        name,
                    ),
                )
                if item["state"] == "succeeded":
                    score = min(
                        item["poses"],
                        key=lambda pose: (pose["affinity_kcal_mol"], pose["model"]),
                    )
                    atomic_bytes(
                        args.run_dir / "poses" / f"{name}.pdbqt",
                        item["pdbqt"].encode("ascii"),
                    )
                    db.execute(
                        """UPDATE ligands SET state='succeeded', score=?,best_model=?,pose_sha256=?,
                           worker=?,job=?,error=NULL WHERE id=?""",
                        (
                            score["affinity_kcal_mol"],
                            score["model"],
                            item["pose_sha256"],
                            job["worker_id"],
                            row["job"],
                            name,
                        ),
                    )
                else:
                    db.execute(
                        """UPDATE ligands SET state=CASE WHEN attempts<? THEN 'pending' ELSE 'failed' END,
                           worker=?,job=?,error=? WHERE id=?""",
                        (args.attempts, job["worker_id"], row["job"], error, name),
                    )
            db.execute(
                """UPDATE batches SET state='done', assigned_worker=?,runtime_attempt=?,result_digest=?,
                   cache_hits=?,cache_misses=?,staging_ms=?,error=? WHERE id=?""",
                (
                    job["worker_id"],
                    job["attempt"],
                    result_digest,
                    metrics.get("cache_hits"),
                    metrics.get("cache_misses"),
                    metrics.get("staging_ms"),
                    None if records else failure,
                    row["id"],
                ),
            )


def csv_results(db, path):
    with tempfile.NamedTemporaryFile(
        mode="w", newline="", dir=path.parent, delete=False
    ) as output:
        temporary = Path(output.name)
        try:
            cursor = db.execute(
                """SELECT l.id,l.class,l.seed,l.sha256,l.state,l.attempts,l.score AS vina_kcal_mol,
                   l.best_model,l.pose_sha256,l.worker,l.job,l.error,
                   a.executable_version,a.executable_sha256,a.platform
                   FROM ligands l LEFT JOIN batches b ON b.job=l.job
                   LEFT JOIN attempts a ON a.batch=b.id AND a.ligand=l.id
                   ORDER BY CASE WHEN l.score IS NULL THEN 1 ELSE 0 END, l.score,l.id""",
            )
            writer = csv.writer(output)
            writer.writerow(column[0] for column in cursor.description)
            writer.writerows(cursor)
            output.flush()
            os.fsync(output.fileno())
            output.close()
            os.replace(temporary, path)
        finally:
            temporary.unlink(missing_ok=True)


def results(db, args):
    csv_results(db, args.run_dir / "ranking.csv")
    states = dict(db.execute("SELECT state,count(*) FROM ligands GROUP BY state"))
    assigned = dict(
        db.execute(
            """SELECT coalesce(b.assigned_worker,'unassigned'),count(*) FROM attempts a
           JOIN batches b ON a.batch=b.id WHERE a.state='succeeded' GROUP BY b.assigned_worker""",
        )
    )
    totals = db.execute(
        "SELECT count(*),sum(cache_hits),sum(cache_misses),sum(staging_ms) FROM batches"
    ).fetchone()
    started = float(
        db.execute("SELECT value FROM run WHERE key='started'").fetchone()[0]
    )
    with db:
        db.execute(
            "INSERT OR IGNORE INTO run VALUES ('finished',?)", (str(time.time()),)
        )
    finished = float(
        db.execute("SELECT value FROM run WHERE key='finished'").fetchone()[0]
    )
    elapsed = max(0.001, finished - started)
    result = {
        "schema": 1,
        "policy": args.policy,
        "states": states,
        "elapsed_seconds": elapsed,
        "ligands_per_second": states.get("succeeded", 0) / elapsed,
        "succeeded_by_worker": assigned,
        "batches": totals[0],
        "cache_hits": totals[1],
        "cache_misses": totals[2],
        "staging_ms": totals[3],
        "ranking": str(args.run_dir / "ranking.csv"),
        "run_db": str(args.run_dir / "run.sqlite3"),
    }
    atomic_bytes(args.run_dir / "summary.json", encoded(result))
    return result


def run(args):
    require(args.pool and IDENTIFIER.fullmatch(args.pool), "invalid pool label")
    require(
        args.policy != "locality" or not args.workers,
        "locality uses the full pool label",
    )
    require(
        Path(args.runner).is_absolute(), "runner must be a preinstalled absolute path"
    )
    require(
        1 <= args.cpus <= 256 and 1 <= args.memory_mib <= 1024 * 1024,
        "invalid resource request",
    )
    require(
        1 <= args.initial_batch <= args.max_batch <= MAX_BATCH, "invalid batch limits"
    )
    require(
        1 <= args.attempts <= 10 and 1 <= args.max_inflight <= 256, "invalid run limits"
    )
    require(
        all(
            math.isfinite(value) and value > 0
            for value in (
                args.target_seconds,
                args.queue_timeout,
                args.deadline,
                args.poll,
            )
        ),
        "invalid time setting",
    )
    args.run_dir.mkdir(parents=True, exist_ok=True)
    (args.run_dir / "batches").mkdir(exist_ok=True)
    (args.run_dir / "poses").mkdir(exist_ok=True)
    with (args.run_dir / ".driver.lock").open("ab") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise RuntimeError("the run already has an active driver") from error
        with sqlite3.connect(args.run_dir / "run.sqlite3") as db:
            db.row_factory = sqlite3.Row
            db.execute("PRAGMA journal_mode=WAL")
            db.execute("PRAGMA foreign_keys=ON")
            manifest_path = args.dataset / "manifest.json"
            manifest = load_json(manifest_path, 256 * 1024 * 1024)
            require(
                manifest["schema"] == 1 and manifest["scoring"] == "vina",
                "unsupported prepared dataset",
            )
            options = configuration(manifest["options"])
            members = manifest["ligands"]
            require(
                isinstance(members, list) and members, "prepared dataset has no ligands"
            )
            ids = set()
            for member in members:
                name = member["id"]
                require(
                    IDENTIFIER.fullmatch(name)
                    and name.lower() not in ids
                    and DIGEST.fullmatch(member["sha256"]),
                    "invalid or duplicate prepared ligand",
                )
                ids.add(name.lower())
            require(
                DIGEST.fullmatch(manifest["receptor"]["sha256"]),
                "invalid prepared receptor digest",
            )
            runner_hash = digest(Path(__file__).with_name("screen_worker.py"))
            initialize(db, args, manifest, digest(manifest_path), runner_hash)
            pending_sql = (
                "SELECT 1 FROM ligands WHERE state IN ('pending','active') LIMIT 1"
            )
            if not db.execute(pending_sql).fetchone():
                return results(db, args)
            mesh = Mesh(args.mesh, args.controller)
            receptor = args.dataset / "receptor.pdbqt"
            require(
                digest(receptor) == manifest["receptor"]["sha256"],
                "prepared receptor changed",
            )
            receptor_hash = mesh.put(receptor)
            require(
                receptor_hash == manifest["receptor"]["sha256"],
                "uploaded receptor identity differs",
            )
            deadline = time.monotonic() + args.deadline
            while time.monotonic() < deadline:
                reconcile(db, mesh, args)
                if not db.execute(pending_sql).fetchone():
                    return results(db, args)
                submit_pending(db, mesh, args, receptor_hash)
                workers = discover(mesh, args)
                while reserve(db, args, options, receptor_hash, runner_hash, workers):
                    pass
                submit_pending(db, mesh, args, receptor_hash)
                time.sleep(args.poll)
    raise RuntimeError(
        "driver deadline reached; rerun with the same dataset, policy and run directory"
    )


def run_arguments(parser):
    parser.add_argument("dataset", type=Path)
    parser.add_argument("--run-dir", type=Path, required=True)
    parser.add_argument("--mesh", default="mesh")
    parser.add_argument(
        "--controller",
        default=os.environ.get("MESH_CONTROLLER", "http://127.0.0.1:50051"),
    )
    parser.add_argument(
        "--runner", required=True, help="same absolute worker runner path on each host"
    )
    parser.add_argument("--pool", required=True, help="dedicated worker label")
    parser.add_argument(
        "--workers",
        nargs="*",
        default=[],
        help="worker names for static or adaptive runs",
    )
    parser.add_argument(
        "--policy", choices=["static", "adaptive", "locality"], default="locality"
    )
    parser.add_argument("--cpus", type=int, default=1)
    parser.add_argument("--memory-mib", type=int, default=256)
    parser.add_argument("--initial-batch", type=int, default=1)
    parser.add_argument("--max-batch", type=int, default=8)
    parser.add_argument("--target-seconds", type=float, default=15)
    parser.add_argument(
        "--attempts", type=int, default=3, help="application attempts per failed ligand"
    )
    parser.add_argument("--max-inflight", type=int, default=32)
    parser.add_argument("--queue-timeout", type=float, default=120)
    parser.add_argument("--deadline", type=float, default=3600)
    parser.add_argument("--poll", type=float, default=0.25)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    preparation = commands.add_parser("prepare")
    preparation.add_argument("--receptor", type=Path, required=True)
    preparation.add_argument("--ligands", type=Path, required=True)
    preparation.add_argument("--config", type=Path, required=True)
    preparation.add_argument("--labels", type=Path)
    preparation.add_argument("--source-record", type=Path)
    preparation.add_argument("--output", type=Path, required=True)
    run_arguments(commands.add_parser("run"))
    args = parser.parse_args()
    try:
        report = prepare(args) if args.command == "prepare" else run(args)
        print(json.dumps(report, indent=2, allow_nan=False))
        return 2 if report.get("states", {}).get("failed") else 0
    except (
        OSError,
        ImportError,
        ValueError,
        TypeError,
        KeyError,
        RuntimeError,
        sqlite3.Error,
        subprocess.SubprocessError,
    ) as error:
        parser.exit(1, f"screen: {error}\n")
    except KeyboardInterrupt:
        parser.exit(130, "screen: interrupted; resume using the same run directory\n")


if __name__ == "__main__":
    raise SystemExit(main())
