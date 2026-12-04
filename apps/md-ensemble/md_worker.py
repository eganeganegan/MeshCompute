#!/usr/bin/env python3
"""Installed Mesh worker for GROMACS simulation and coordinate analysis."""

import argparse
import hashlib
import json
import math
import os
import platform
import re
import shutil
import subprocess
import tarfile
import tempfile
import time
from pathlib import Path, PurePosixPath

ARCHIVE_LIMIT = 512 * 1024**2
NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,95}")
STEP = re.compile(r"^step\s*=\s*(\d+)\s*$", re.MULTILINE)


def require(condition, message):
    if not condition:
        raise ValueError(message)


def sha(path):
    with path.open("rb") as stream:
        return "sha256:" + hashlib.file_digest(stream, "sha256").hexdigest()


def json_bytes(data):
    return (
        json.dumps(data, sort_keys=True, separators=(",", ":"), allow_nan=False) + "\n"
    ).encode()


def atomic(path, data):
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as stream:
        temp = Path(stream.name)
        try:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
            stream.close()
            os.replace(temp, path)
        finally:
            temp.unlink(missing_ok=True)


def pack(destination, directory, record):
    files = {p.name: sha(p) for p in sorted(directory.iterdir()) if p.is_file()}
    require(
        all(NAME.fullmatch(name) and name != "record.json" for name in files),
        "invalid bundle file name",
    )
    require(
        sum((directory / name).stat().st_size for name in files) <= ARCHIVE_LIMIT,
        "MD bundle exceeds 512 MiB",
    )
    with tempfile.NamedTemporaryFile(dir=destination.parent, delete=False) as stream:
        temp = Path(stream.name)
    try:
        with tarfile.open(temp, "w") as archive:
            payload = json_bytes({**record, "files": files})
            descriptor = tarfile.TarInfo("record.json")
            descriptor.size = len(payload)
            import io

            archive.addfile(descriptor, io.BytesIO(payload))
            for name in files:
                archive.add(directory / name, arcname=name, recursive=False)
        os.replace(temp, destination)
    finally:
        temp.unlink(missing_ok=True)


def unpack(source, directory):
    require(source.stat().st_size <= ARCHIVE_LIMIT + 4 * 1024**2, "oversized bundle")
    seen = set()
    total = 0
    with tarfile.open(source, "r:") as archive:
        for member in archive:
            require(
                member.isfile()
                and NAME.fullmatch(member.name)
                and member.name not in seen,
                "invalid bundle member",
            )
            require(len(seen) < 10000, "too many bundle members")
            seen.add(member.name)
            total += member.size
            require(total <= ARCHIVE_LIMIT + 1024**2, "oversized bundle content")
            with (
                archive.extractfile(member) as data,
                (directory / member.name).open("xb") as out,
            ):
                shutil.copyfileobj(data, out)
    record_path = directory / "record.json"
    require(record_path.stat().st_size <= 1024**2, "oversized bundle record")
    record = json.loads(record_path.read_bytes())
    files = record["files"]
    require(seen == {"record.json", *files}, "bundle manifest differs from members")
    for name, digest in files.items():
        require(sha(directory / name) == digest, f"bundle member changed: {name}")
    record_path.unlink()
    return record


def call(argv, *, cwd=None, stdin=None, env=None, timeout=3600):
    result = subprocess.run(
        list(map(str, argv)),
        cwd=cwd,
        input=stdin,
        env=env,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        timeout=timeout,
        check=False,
    )
    if result.returncode:
        raise RuntimeError(
            f"GROMACS command {argv[1]} exited {result.returncode}\n{result.stdout[-5000:]}"
        )
    return result.stdout


def library_identity(executable):
    system = platform.system()
    if system == "Linux":
        dependencies = subprocess.check_output(
            ["ldd", executable], text=True, timeout=15
        )
        match = re.search(r"^\s*libgromacs\S*\s*=>\s*(\S+)", dependencies, re.MULTILINE)
        return sha(Path(match[1]).resolve()) if match else None
    if system == "Darwin":
        dependencies = subprocess.check_output(
            ["otool", "-L", executable], text=True, timeout=15
        )
        match = re.search(
            r"^\s*(\S*/libgromacs\S*\.dylib)\s", dependencies, re.MULTILINE
        )
        if match:
            library = Path(match[1])
            if str(library).startswith("@rpath/"):
                library = executable.parent.parent / "lib" / library.name
            return sha(library.resolve())
    return None


def probe():
    executable = shutil.which("gmx")
    require(executable, "install native thread-MPI gmx on the worker PATH")
    executable = Path(executable).absolute()
    report = call([executable, "--version"], timeout=15)
    match = re.search(r"^Executable:\s*(.+)$", report, flags=re.MULTILINE)
    require(match is not None, "missing GROMACS executable identity")
    resolved = Path(match[1].strip()).resolve()
    build = report[report.index("GROMACS version:") :].strip()
    require(
        re.search(r"^MPI library:\s+thread_mpi", build, re.MULTILINE),
        "expected the thread-MPI GROMACS executable",
    )
    return {
        "command": str(executable),
        "executable_sha256": sha(resolved),
        "libgromacs_sha256": library_identity(resolved),
        "engine": "gromacs-cpu-v1",
        "build": build,
        "os": platform.system(),
        "arch": platform.machine(),
        "host": platform.node(),
        "runner_sha256": sha(Path(__file__)),
    }


def compatibility(identity):
    return {
        name: identity[name]
        for name in (
            "engine",
            "os",
            "arch",
            "build",
            "executable_sha256",
            "libgromacs_sha256",
            "runner_sha256",
        )
    }


def read_mdp(path):
    parameters = {}
    for line in path.read_text().splitlines():
        line = line.split(";", 1)[0].strip()
        if line:
            key, value = line.split("=", 1)
            key = key.strip().lower().replace("_", "-")
            require(key not in parameters, f"duplicate MDP option {key}")
            parameters[key] = value.strip()
    return parameters


def effective_mdp(template, spec):
    mdp = read_mdp(template)
    require(
        mdp.get("integrator") in {"md", "sd"},
        "use md or sd for fresh ensemble trajectories",
    )
    require(
        int(mdp.get("init-step", 0)) == 0 and float(mdp.get("tinit", 0)) == 0,
        "fresh trajectories require time and step zero",
    )
    require(
        mdp.get("tc-grps", "System").casefold() == "system",
        "temperature sweeps support one System group",
    )
    require(
        mdp.get("free-energy", "no") == "no" or spec["lambda"] is not None,
        "explicit lambda windows are required for active free energy",
    )
    mdp.update(
        {
            "nsteps": str(spec["steps"]),
            "nstxout-compressed": str(spec["stride"]),
            "gen-vel": "yes",
            "gen-seed": str(spec["seed"]),
            "ld-seed": str(spec["seed"]),
            "continuation": "no",
            "gen-temp": str(spec["temperature_K"]),
            "ref-t": str(spec["temperature_K"]),
        }
    )
    if spec["lambda"] is not None:
        mdp.update(
            {
                "free-energy": "yes",
                "fep-lambdas": " ".join(map(str, spec["lambda_values"])),
                "init-lambda-state": str(spec["lambda"]),
                "calc-lambda-neighbors": "-1",
                "nstdhdl": str(spec["stride"]),
                "dhdl-derivatives": "yes",
                "separate-dhdl-file": "yes",
            }
        )
    return "".join(f"{key} = {value}\n" for key, value in mdp.items())


def checked_system(root, expected):
    manifest = root / "manifest.json"
    require(sha(manifest) == expected, "system manifest changed")
    entries = json.loads(manifest.read_bytes())["files"]
    for name, digest in entries.items():
        path = PurePosixPath(name)
        require(
            not path.is_absolute() and all(NAME.fullmatch(part) for part in path.parts),
            "unsafe system path",
        )
        file = root.joinpath(*path.parts)
        require(
            file.is_file() and not file.is_symlink() and sha(file) == digest,
            f"system input changed: {name}",
        )


def checkpoint_step(executable, path):
    dump = call([executable, "dump", "-cp", path], timeout=30)
    match = STEP.search(dump)
    require(match is not None, "missing checkpoint step")
    return int(match[1])


def block_outputs(block, store, end, alchemical):
    for extension in ("xtc", "edr", "log", "gro"):
        paths = list(block.glob(f"md*.{extension}"))
        require(len(paths) == 1, f"expected one {extension} output at step {end}")
        paths[0].rename(
            store / (f"s{end}.{extension}" if extension != "gro" else "final.gro")
        )
    dhdl = list(block.glob("dhdl*.xvg"))
    if alchemical:
        require(
            len(dhdl) == 1 and dhdl[0].stat().st_size > 0,
            "lambda window has no native dhdl output",
        )
        dhdl[0].rename(store / f"s{end}.dhdl.xvg")


def simulate(spec_file, resume):
    root = Path.cwd()
    spec = json.loads(spec_file.read_bytes())
    identity = probe()
    executable = identity["command"]
    spec_hash = sha(spec_file)
    require(
        identity["runner_sha256"] == spec["runner_sha256"]
        and spec["engine"] == identity["engine"],
        "wrong worker adapter",
    )
    require(
        int(os.environ["MESH_CPU_SLOTS"]) == spec["cpus"],
        "unexpected Mesh CPU reservation",
    )
    system = root / "system"
    checked_system(system, spec["system_sha256"])
    start = root / "selected.gro" if spec["start_sha256"] else system / "start.gro"
    if spec["start_sha256"]:
        require(sha(start) == spec["start_sha256"], "adaptive start changed")
    env = {**os.environ, "GMXLIB": str(system)}
    with tempfile.TemporaryDirectory(dir=root) as scratch:
        work = Path(scratch)
        store = work / "store"
        store.mkdir()
        completed = 0
        blocks = []
        if resume:
            record = unpack(resume, store)
            require(
                record["kind"] == "checkpoint"
                and record["spec_sha256"] == spec_hash
                and compatibility(record["worker"]) == compatibility(identity),
                "restart requires the same spec and GROMACS build, platform, and adapter",
            )
            completed = record["completed_steps"]
            blocks = record["blocks"]
            require(
                completed == checkpoint_step(executable, store / "state.cpt")
                and blocks
                == list(range(spec["chunk_steps"], completed + 1, spec["chunk_steps"]))
                and 0 < completed < spec["steps"],
                "incomplete or inconsistent checkpoint lineage",
            )
        else:
            shutil.copyfile(start, store / "initial.gro")
            (store / "input.mdp").write_text(effective_mdp(system / "base.mdp", spec))
            call(
                [
                    executable,
                    "grompp",
                    "-f",
                    store / "input.mdp",
                    "-c",
                    start,
                    "-p",
                    system / "topol.top",
                    "-o",
                    store / "run.tpr",
                    "-pp",
                    store / "resolved.top",
                    "-po",
                    store / "resolved.mdp",
                ],
                cwd=work,
                env=env,
                timeout=120,
            )
        dt = float(read_mdp(store / "input.mdp")["dt"])
        require(math.isfinite(dt) and dt > 0, "invalid time step")
        started = time.monotonic()
        resumed_step = completed
        record = {
            "schema": 1,
            "spec": spec,
            "spec_sha256": spec_hash,
            "worker": identity,
            "initial_sha256": sha(store / "initial.gro"),
            "dt_ps": dt,
            "resumed_step": resumed_step,
            "resumed_sha256": sha(resume) if resume else None,
            "execution_id": os.environ.get("MESH_EXECUTION_ID"),
        }
        while completed < spec["steps"]:
            end = min(completed + spec["chunk_steps"], spec["steps"])
            block = work / "block"
            block.mkdir()
            argv = [
                executable,
                "mdrun",
                "-s",
                store / "run.tpr",
                "-deffnm",
                "md",
                "-nsteps",
                end - completed,
                "-cpo",
                "state.cpt",
                "-ntmpi",
                "1",
                "-ntomp",
                str(spec["cpus"]),
                "-pin",
                "off",
                "-nb",
                "cpu",
                "-pme",
                "cpu",
                "-reprod",
            ]
            if spec["lambda"] is not None:
                argv += ["-dhdl", "dhdl.xvg"]
            if completed:
                argv += ["-cpi", store / "state.cpt", "-noappend"]
            launch = time.monotonic()
            call(argv, cwd=block, env=env)
            compute_seconds = time.monotonic() - launch
            require(
                checkpoint_step(executable, block / "state.cpt") == end,
                f"GROMACS did not reach step {end}",
            )
            block_outputs(block, store, end, spec["lambda"] is not None)
            (block / "state.cpt").replace(store / "state.cpt")
            (store / f"s{end}.seconds").write_text(f"{compute_seconds:.9f}\n")
            shutil.rmtree(block)
            completed = end
            blocks.append(end)
            record.update({"completed_steps": completed, "blocks": blocks})
            if completed < spec["steps"]:
                pack(root / "restart.tar", store, {**record, "kind": "checkpoint"})
        record["attempt_wall_seconds"] = time.monotonic() - started
        record["mdrun_seconds"] = sum(
            float((store / f"s{end}.seconds").read_text()) for end in blocks
        )
        pack(root / "simulation.tar", store, {**record, "kind": "simulation"})


def sub(a, b):
    return tuple(x - y for x, y in zip(a, b))


def dot(a, b):
    return sum(x * y for x, y in zip(a, b))


def scale(a, scalar):
    return tuple(x * scalar for x in a)


def cross(a, b):
    x, y, z = a
    p, q, r = b
    return y * r - z * q, z * p - x * r, x * q - y * p


def minimum_image(vector, box):
    # Restricted triclinic GROMACS cell. A 27-cell search finds the closest image
    # after the fractional-coordinate shift for its reduced cell representation.
    if len(box) == 3:
        require(all(x > 0 for x in box), "nonpositive orthorhombic cell")
        return tuple(x - length * round(x / length) for x, length in zip(vector, box))
    require(len(box) == 9, "expected a periodic GRO cell")
    a = (box[0], box[3], box[4])
    b = (box[5], box[1], box[6])
    c = (box[7], box[8], box[2])
    volume = dot(a, cross(b, c))
    require(volume > 0, "invalid triclinic cell")
    f = tuple(
        round(dot(vector, base) / volume)
        for base in (cross(b, c), cross(c, a), cross(a, b))
    )
    image = min(
        (
            sub(
                vector,
                tuple(
                    (f[0] + i) * a[axis] + (f[1] + j) * b[axis] + (f[2] + k) * c[axis]
                    for axis in range(3)
                ),
            )
            for i in (-1, 0, 1)
            for j in (-1, 0, 1)
            for k in (-1, 0, 1)
        ),
        key=lambda delta: dot(delta, delta),
    )
    return image


def dihedral(points, box):
    p0, p1, p2, p3 = points
    a = minimum_image(sub(p0, p1), box)
    b = minimum_image(sub(p2, p1), box)
    c = minimum_image(sub(p3, p2), box)
    norm = math.sqrt(dot(b, b))
    require(norm > 0, "degenerate dihedral central bond")
    axis = scale(b, 1 / norm)
    v = sub(a, scale(axis, dot(a, axis)))
    w = sub(c, scale(axis, dot(c, axis)))
    require(min(dot(v, v), dot(w, w)) > 1e-15, "collinear dihedral")
    return math.degrees(math.atan2(dot(cross(axis, v), w), dot(v, w)))


def cluster_key(angles, divisions):
    return ",".join(
        str(int(((angle + 180) % 360) * divisions / 360)) for angle in angles
    )


def frame_distance(angles, key, divisions):
    width = 360 / divisions
    centers = [(-180 + (int(i) + 0.5) * width) for i in key.split(",")]
    return sum(
        (((angle - center + 180) % 360) - 180) ** 2
        for angle, center in zip(angles, centers)
    )


def frames(file, features):
    required = {number - 1 for atoms in features for number in atoms}
    with file.open() as stream:
        while title := stream.readline():
            count_line = stream.readline()
            count = int(count_line)
            require(count > max(required), "feature atom outside GRO frame")
            data = [stream.readline() for _ in range(count)]
            require(
                all(len(data[index]) >= 44 for index in required),
                "truncated coordinates",
            )
            coordinates = {
                index: tuple(float(data[index][i : i + 8]) for i in (20, 28, 36))
                for index in required
            }
            cell = stream.readline()
            box = [float(x) for x in cell.split()]
            match = re.search(r"\b(?:step|step\s*)=\s*(\d+)", title)
            require(match is not None, "missing GROMACS frame step")
            angles = [
                dihedral([coordinates[index - 1] for index in atoms], box)
                for atoms in features
            ]
            yield int(match[1]), angles, "".join([title, count_line, *data, cell])


def dhdl_rows(paths):
    count = 0
    last = -math.inf
    minimum = math.inf
    maximum = -math.inf
    for path in paths:
        for line in path.read_text().splitlines():
            if line.strip() and not line.startswith(("#", "@")):
                numbers = [float(value) for value in line.split()]
                require(
                    len(numbers) >= 2
                    and all(math.isfinite(value) for value in numbers),
                    "invalid dhdl samples",
                )
                if numbers[0] > last:
                    count += 1
                    last = numbers[0]
                    minimum = min(minimum, *numbers[1:])
                    maximum = max(maximum, *numbers[1:])
    require(count > 0, "no dhdl samples")
    return {"rows": count, "min_kj_mol": minimum, "max_kj_mol": maximum}


def analyze(bundle):
    identity = probe()
    with tempfile.TemporaryDirectory() as scratch:
        store = Path(scratch)
        source = unpack(bundle, store)
        require(
            source["kind"] == "simulation", "analysis expects a complete simulation"
        )
        spec = source["spec"]
        require(
            spec["runner_sha256"] == identity["runner_sha256"],
            "analysis adapter revision mismatch",
        )
        records = []
        candidates = {}
        candidate_bytes = 0
        last = -spec["stride"]
        for end in source["blocks"]:
            output = store / "frames.gro"
            call(
                [
                    identity["command"],
                    "trjconv",
                    "-s",
                    store / "initial.gro",
                    "-f",
                    store / f"s{end}.xtc",
                    "-o",
                    output,
                    "-pbc",
                    "none",
                ],
                stdin="0\n",
                timeout=600,
            )
            for step, angles, coordinates in frames(output, spec["features"]):
                if step == last:
                    continue
                require(
                    step == last + spec["stride"],
                    "missing or reordered trajectory frame",
                )
                last = step
                if step < spec["burn_in_steps"]:
                    continue
                key = cluster_key(angles, spec["bins"])
                records.append([step, *angles])
                distance = frame_distance(angles, key, spec["bins"])
                if key not in candidates:
                    candidate_bytes += len(coordinates)
                    require(
                        candidate_bytes <= 64 * 1024**2,
                        "adaptive coordinate candidates exceed 64 MiB",
                    )
                if key not in candidates or distance < candidates[key]["distance"]:
                    candidates[key] = {
                        "step": step,
                        "coordinates": coordinates,
                        "distance": distance,
                    }
            output.unlink()
        require(
            last == spec["steps"] and records,
            "trajectory ended before the expected frame",
        )
        document = {
            "schema": 1,
            "spec_sha256": source["spec_sha256"],
            "trajectory_sha256": sha(bundle),
            "worker": identity,
            "simulation": source,
            "frames": records,
            "candidates": candidates,
        }
        if spec["lambda"] is not None:
            document["dhdl"] = dhdl_rows(
                store / f"s{end}.dhdl.xvg" for end in source["blocks"]
            )
        atomic(Path("analysis.json"), json_bytes(document))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("probe")
    sim = commands.add_parser("simulate")
    sim.add_argument("restart", type=Path, nargs="?")
    commands.add_parser("analyze")
    args = parser.parse_args()
    try:
        if args.command == "probe":
            print(json_bytes(probe()).decode(), end="")
        elif args.command == "simulate":
            simulate(Path("spec.json"), args.restart)
        else:
            analyze(Path("simulation.tar"))
    except (
        ValueError,
        RuntimeError,
        OSError,
        KeyError,
        subprocess.SubprocessError,
        tarfile.TarError,
    ) as error:
        parser.exit(1, f"mesh-md-worker: {error}\n")


if __name__ == "__main__":
    main()
