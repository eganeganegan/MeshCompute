#!/usr/bin/env python3
"""Exercise lost-driver recovery and per-ligand retries through real Mesh and Vina."""

import argparse
import csv
import json
import os
import secrets
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from lan import collect_workers, first_line, stop
from screen_worker import atomic_bytes, digest_bytes, encoded, require

HERE = Path(__file__).resolve().parent


def exercise(args):
    binary = str(args.mesh.resolve(strict=True))
    with tempfile.TemporaryDirectory(prefix="mesh-screen-verify-") as tmp:
        root = Path(tmp)
        bin_dir = root / "bin"
        bin_dir.mkdir()
        runner = bin_dir / "mesh-screen-worker"
        shutil.copyfile(HERE / "screen_worker.py", runner)
        runner.chmod(0o755)
        (bin_dir / "vina").symlink_to(args.vina.resolve(strict=True))
        # The invalid atom type reaches the real executable. The valid member shares
        # its first batch and must be published once even after the driver is killed.
        dataset = root / "dataset"
        shutil.copytree(args.control_dataset, dataset)
        manifest_file = dataset / "manifest.json"
        manifest = json.loads(manifest_file.read_text())
        member = manifest["ligands"][0]
        source = (dataset / "ligands" / f"{member['id']}.pdbqt").read_bytes()
        lines = source.splitlines(keepends=True)
        index = next(i for i, line in enumerate(lines) if line.startswith(b"ATOM"))
        lines[index] = lines[index][:77] + b"NoSuchVinaType\n"
        invalid = b"".join(lines)
        (dataset / "ligands" / "broken.pdbqt").write_bytes(invalid)
        manifest["ligands"].append(
            {**member, "id": "broken", "sha256": digest_bytes(invalid)}
        )
        manifest["options"]["exhaustiveness"] = 8
        atomic_bytes(manifest_file, encoded(manifest))
        token = secrets.token_hex(32)
        env = {
            **os.environ,
            "PATH": str(bin_dir) + os.pathsep + os.environ["PATH"],
            "MESH_OPERATOR_TOKEN": token,
            "MESH_WORKER_TOKEN": secrets.token_hex(32),
        }
        env.pop("MESH_CA", None)
        env.pop("MESH_TLS_CERT", None)
        env.pop("MESH_TLS_KEY", None)
        log = root / "process.log"
        children = []
        with log.open("w") as stderr:
            try:
                controller = subprocess.Popen(
                    [binary, "controller", "start", "--listen", "127.0.0.1:0"],
                    cwd=root,
                    env=env,
                    stdout=subprocess.PIPE,
                    stderr=stderr,
                    text=True,
                )
                children.append(controller)
                url = first_line(controller, "loopback controller")
                worker = subprocess.Popen(
                    [
                        binary,
                        "worker",
                        "start",
                        "--controller",
                        url,
                        "--name",
                        "validate",
                        "--labels",
                        "validate",
                        "--cpu-slots",
                        "1",
                        "--max-concurrency",
                        "1",
                        "--probe-executables",
                        "mesh-screen-worker,vina",
                        "--cache-capacity",
                        "32M",
                        "--no-benchmark",
                    ],
                    cwd=root,
                    env=env,
                    stdout=stderr,
                    stderr=stderr,
                )
                children.append(worker)
                saved_env = os.environ.get("MESH_OPERATOR_TOKEN")
                os.environ["MESH_OPERATOR_TOKEN"] = token
                try:
                    collect_workers(binary, url, {"validate"})
                finally:
                    if saved_env is None:
                        os.environ.pop("MESH_OPERATOR_TOKEN", None)
                    else:
                        os.environ["MESH_OPERATOR_TOKEN"] = saved_env
                run_dir = root / "run"
                command = [
                    sys.executable,
                    str(HERE / "screen.py"),
                    "run",
                    str(dataset),
                    "--mesh",
                    binary,
                    "--controller",
                    url,
                    "--run-dir",
                    str(run_dir),
                    "--runner",
                    str(runner),
                    "--pool",
                    "validate",
                    "--policy",
                    "static",
                    "--initial-batch",
                    "2",
                    "--max-batch",
                    "2",
                    "--attempts",
                    "2",
                    "--deadline",
                    "90",
                ]
                driver = subprocess.Popen(
                    command, env=env, stdout=stderr, stderr=stderr
                )
                children.append(driver)
                end = time.monotonic() + 25
                batch = None
                while time.monotonic() < end and driver.poll() is None:
                    time.sleep(0.05)
                    if not (run_dir / "run.sqlite3").is_file():
                        continue
                    with sqlite3.connect(run_dir / "run.sqlite3") as db:
                        try:
                            batch = db.execute(
                                "SELECT id,job FROM batches WHERE state='active' LIMIT 1"
                            ).fetchone()
                        except sqlite3.OperationalError:
                            continue
                    if batch:
                        break
                require(
                    batch,
                    f"did not see an active submitted batch: {log.read_text()[-3000:]}",
                )
                driver.kill()
                driver.wait(timeout=10)
                resumed = subprocess.run(
                    command,
                    env=env,
                    capture_output=True,
                    text=True,
                    timeout=100,
                    check=False,
                )
                require(
                    resumed.returncode == 2,
                    f"expected one exhausted ligand: {resumed.stderr or resumed.stdout}",
                )
                summary = json.loads(resumed.stdout)
                require(
                    summary["states"] == {"failed": 1, "succeeded": 1},
                    "unexpected partial failure report",
                )
                with (run_dir / "ranking.csv").open(newline="") as source:
                    rows = {row["id"]: row for row in csv.DictReader(source)}
                require(
                    rows[member["id"]]["attempts"] == "1",
                    "successful ligand was run again",
                )
                require(
                    rows["broken"]["attempts"] == "2",
                    "failed ligand did not exhaust its own retry budget",
                )
                require(
                    int(rows[member["id"]]["job"]) == batch[1],
                    "resumed driver lost original job",
                )
                with sqlite3.connect(run_dir / "run.sqlite3") as db:
                    require(
                        db.execute("SELECT count(*) FROM batches").fetchone()[0] == 2,
                        "duplicated or missing batch",
                    )
                print(json.dumps(summary, indent=2))
            except Exception:
                print(log.read_text()[-6000:], file=sys.stderr)
                raise
            finally:
                for child in reversed(children):
                    stop(child)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("control_dataset", type=Path)
    parser.add_argument("--mesh", type=Path, required=True)
    parser.add_argument("--vina", type=Path, required=True)
    exercise(parser.parse_args())


if __name__ == "__main__":
    main()
