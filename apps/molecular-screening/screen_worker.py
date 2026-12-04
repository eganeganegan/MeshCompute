#!/usr/bin/env python3
"""Installed MeshCompute worker entry point for rigid-receptor AutoDock Vina."""

import argparse
import hashlib
import json
import math
import os
import platform
import re
import shutil
import subprocess
import tempfile
import time
from pathlib import Path

MAX_BATCH = 32
MAX_STRUCTURE_BYTES = 16 * 1024 * 1024
MAX_POSE_BYTES = 2 * 1024 * 1024
SUPPORTED = {("Darwin", "arm64"), ("Linux", "x86_64")}
IDENTIFIER = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,95}")
DIGEST = re.compile(r"sha256:[0-9a-f]{64}")
VERSION = re.compile(r"AutoDock Vina v[0-9]+\.[0-9]+\.[0-9]+")


def require(condition, message):
    if not condition:
        raise ValueError(message)


def digest_bytes(data):
    return "sha256:" + hashlib.sha256(data).hexdigest()


def digest(path):
    with path.open("rb") as stream:
        return "sha256:" + hashlib.file_digest(stream, "sha256").hexdigest()


def encoded(document):
    return (
        json.dumps(document, sort_keys=True, separators=(",", ":"), allow_nan=False)
        + "\n"
    ).encode()


def atomic_bytes(path, data):
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as output:
        temporary = Path(output.name)
        try:
            output.write(data)
            output.flush()
            os.fsync(output.fileno())
            output.close()
            os.replace(temporary, path)
        finally:
            temporary.unlink(missing_ok=True)


def load_json(path, limit=32 * 1024 * 1024):
    require(path.stat().st_size <= limit, f"oversized JSON file {path}")
    return json.loads(path.read_bytes())


def configuration(raw):
    require(isinstance(raw, dict), "docking parameters must be a JSON object")
    require(
        set(raw)
        <= {
            "center",
            "size",
            "seed",
            "exhaustiveness",
            "num_modes",
            "energy_range",
            "timeout_seconds",
            "vina_version",
        },
        "unknown docking parameter",
    )
    options = {
        "seed": 1045208650,
        "exhaustiveness": 8,
        "num_modes": 9,
        "energy_range": 3.0,
        "timeout_seconds": 120,
        "vina_version": "AutoDock Vina v1.2.7",
        **raw,
    }
    for key in ("center", "size"):
        vector = options.get(key)
        require(
            isinstance(vector, list)
            and len(vector) == 3
            and all(
                type(value) in (int, float) and math.isfinite(value) for value in vector
            ),
            f"{key} must contain three finite numbers in angstroms",
        )
        options[key] = [float(value) for value in vector]
    require(
        all(0 < value <= 126 for value in options["size"]),
        "size edges must be in (0, 126] Å",
    )
    for key, lower, upper in (
        ("seed", 0, 2**63 - 1),
        ("exhaustiveness", 1, 1024),
        ("num_modes", 1, 100),
        ("timeout_seconds", 1, 3600),
    ):
        require(
            type(options[key]) is int and lower <= options[key] <= upper,
            f"invalid {key}",
        )
    energy = options["energy_range"]
    require(
        type(energy) in (int, float) and math.isfinite(energy) and 0 < energy <= 100,
        "invalid energy_range",
    )
    version = options["vina_version"]
    require(
        isinstance(version, str) and VERSION.fullmatch(version),
        "expected AutoDock Vina version string",
    )
    return options


def structure(path, *, ligand):
    require(
        path.is_file() and not path.is_symlink(),
        f"expected a regular PDBQT file at {path}",
    )
    require(
        0 < path.stat().st_size <= MAX_STRUCTURE_BYTES,
        f"unsupported PDBQT size at {path}",
    )
    contents = path.read_bytes()
    lines = contents.decode("ascii").splitlines()
    atoms = [line for line in lines if line.startswith(("ATOM  ", "HETATM"))]
    require(atoms, f"no atoms in {path}")
    for line in atoms:
        try:
            xyz = [float(line[i : i + 8]) for i in (30, 38, 46)]
            charge, atom_type = line[66:].split()
            valid = (
                all(math.isfinite(value) for value in (*xyz, float(charge)))
                and atom_type.isascii()
            )
        except ValueError:
            valid = False
        require(valid, f"invalid PDBQT atom at {path}")
    roots = sum(line == "ROOT" for line in lines)
    torsions = [line for line in lines if line.startswith("TORSDOF ")]
    require(
        (roots == 1 and len(torsions) == 1) if ligand else (not roots and not torsions),
        f"expected {'one ligand' if ligand else 'a rigid receptor'} at {path}",
    )
    require(
        not any(line.startswith(("MODEL", "ENDMDL")) for line in lines),
        f"multiple models at {path}",
    )
    return contents


def ligand_seed(options, receptor_hash, ligand_id, ligand_hash):
    key = encoded(
        ["mesh-screen-seed-v1", options["seed"], receptor_hash, ligand_id, ligand_hash]
    )
    return 1 + int.from_bytes(hashlib.sha256(key).digest()[:8], "big") % (2**31 - 1)


def pose_scores(text):
    """Parse mode-local Vina scores from a complete multi-model PDBQT payload."""
    scores = []
    current = None
    for line in text.splitlines():
        if line.startswith("MODEL "):
            require(current is None, "nested PDBQT pose")
            words = line.split()
            require(
                len(words) == 2 and int(words[1]) == len(scores) + 1,
                "invalid Vina model number",
            )
            current = {"model": int(words[1])}
        elif line.startswith("REMARK VINA RESULT:"):
            require(
                current is not None and "affinity_kcal_mol" not in current,
                "repeated or unscoped Vina score",
            )
            parts = line.split()[3:]
            require(len(parts) == 3, "malformed Vina result")
            values = [float(value) for value in parts]
            require(
                all(math.isfinite(value) for value in values), "nonfinite Vina result"
            )
            current.update(zip(("affinity_kcal_mol", "rmsd_lb", "rmsd_ub"), values))
        elif line == "ENDMDL":
            require(
                current is not None
                and "affinity_kcal_mol" in current
                and current.pop("has_atoms", False),
                "incomplete Vina pose",
            )
            scores.append(current)
            current = None
        elif current is not None and line.startswith(("ATOM  ", "HETATM")):
            current["has_atoms"] = True
    require(scores and current is None, "missing or truncated Vina poses")
    require(
        all(0 <= score["rmsd_lb"] <= score["rmsd_ub"] for score in scores),
        "invalid Vina pose RMSD bounds",
    )
    return scores


def probe():
    host = platform.system(), platform.machine()
    require(host in SUPPORTED, f"unsupported worker platform {host}")
    command = shutil.which("vina")
    require(
        command and Path(command).is_absolute(),
        "vina must be installed on the worker PATH",
    )
    path = Path(command).resolve()
    version = subprocess.check_output(
        [path, "--version"], text=True, timeout=10
    ).strip()
    require(VERSION.fullmatch(version), f"unsupported docking executable {version!r}")
    return {
        "executable": str(path),
        "version": version,
        "executable_sha256": digest(path),
        "runner_sha256": digest(Path(__file__)),
        "python": platform.python_version(),
        "platform": {"os": host[0], "arch": host[1]},
        "hostname": platform.node(),
    }


def dock(identity, options, receptor, ligand, destination, seed, cpus):
    argv = [
        identity["executable"],
        "--receptor",
        str(receptor),
        "--ligand",
        str(ligand),
        "--scoring",
        "vina",
        "--out",
        str(destination),
        "--seed",
        str(seed),
        "--cpu",
        str(cpus),
        "--exhaustiveness",
        str(options["exhaustiveness"]),
        "--num_modes",
        str(options["num_modes"]),
        "--energy_range",
        str(options["energy_range"]),
    ]
    for name in ("center", "size"):
        for axis, value in zip("xyz", options[name]):
            argv += [f"--{name}_{axis}", str(value)]
    start = time.monotonic()
    with tempfile.TemporaryFile() as log:
        try:
            run = subprocess.run(
                argv,
                stdout=log,
                stderr=subprocess.STDOUT,
                timeout=options["timeout_seconds"],
                check=False,
            )
            if run.returncode:
                log.seek(max(0, log.tell() - 2048))
                raise ValueError(
                    f"Vina exit {run.returncode}: {log.read().decode(errors='replace').strip()}"
                )
            require(
                0 < destination.stat().st_size <= MAX_POSE_BYTES,
                "invalid output pose size",
            )
            contents = destination.read_bytes()
            text = contents.decode("ascii")
            scores = pose_scores(text)
            require(
                len(scores) <= options["num_modes"], "too many models in Vina output"
            )
            result = {
                "state": "succeeded",
                "poses": scores,
                "pdbqt": text,
                "pose_sha256": digest_bytes(contents),
            }
        except (OSError, ValueError, subprocess.TimeoutExpired) as error:
            result = {"state": "failed", "error": str(error)[:4096]}
        finally:
            destination.unlink(missing_ok=True)
    return {**result, "duration_ms": round(1000 * (time.monotonic() - start))}


def run_batch(batch, receptor, destination):
    manifest = load_json(batch / "batch.json", 1024 * 1024)
    require(manifest["schema"] == 1, "unsupported batch schema")
    options = configuration(manifest["options"])
    cpus = int(os.environ["MESH_CPU_SLOTS"])
    require(
        1 <= cpus <= 256 and cpus == manifest["cpus"],
        "worker CPU reservation differs from batch",
    )
    identity = probe()
    require(
        identity["version"] == options["vina_version"],
        "installed Vina version differs from run contract",
    )
    require(
        identity["runner_sha256"] == manifest["runner_sha256"],
        "installed worker script differs from run contract",
    )
    require(
        digest(receptor) == manifest["receptor_sha256"],
        "staged receptor failed verification",
    )
    members = manifest["ligands"]
    require(0 < len(members) <= MAX_BATCH, "invalid batch size")
    records = []
    seen = set()
    with tempfile.TemporaryDirectory() as scratch:
        for member in members:
            name = member["id"]
            require(
                IDENTIFIER.fullmatch(name) and name not in seen,
                "invalid or duplicate ligand identifier",
            )
            seen.add(name)
            ligand = batch / f"{name}.pdbqt"
            require(
                digest(ligand) == member["sha256"],
                f"staged ligand {name} failed verification",
            )
            seed = ligand_seed(
                options, manifest["receptor_sha256"], name, member["sha256"]
            )
            result = dock(
                identity,
                options,
                receptor,
                ligand,
                Path(scratch) / "pose.pdbqt",
                seed,
                cpus,
            )
            records.append(
                {"id": name, "seed": seed, "input_sha256": member["sha256"], **result}
            )
    atomic_bytes(
        destination,
        encoded(
            {
                "schema": 1,
                "batch": manifest["batch"],
                "worker": identity,
                "cpus": cpus,
                "records": records,
            }
        ),
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--probe", action="store_true")
    args = parser.parse_args()
    try:
        if args.probe:
            print(encoded(probe()).decode(), end="")
        else:
            run_batch(Path("batch"), Path("receptor.pdbqt"), Path("results.json"))
    except (
        OSError,
        ValueError,
        KeyError,
        TypeError,
        subprocess.SubprocessError,
    ) as error:
        parser.exit(1, f"mesh-screen-worker: {error}\n")


if __name__ == "__main__":
    main()
