#!/usr/bin/env python3
"""Build a reviewed Git revision twice, package deterministically, optionally sign."""

import argparse
import gzip
import hashlib
import io
import json
import os
from pathlib import Path
import subprocess
import tarfile
import tempfile


def run(args, **kwargs):
    return subprocess.check_output(args, **kwargs)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--signing-key", type=Path)
    parser.add_argument("--unsigned-development", action="store_true")
    args = parser.parse_args()
    if bool(args.signing_key) == args.unsigned_development:
        parser.error("choose --signing-key or --unsigned-development")
    root = Path(__file__).resolve().parents[1]
    subprocess.run(
        ["git", "diff", "--exit-code", "HEAD", "--"],
        cwd=root,
        check=True,
        stdout=subprocess.DEVNULL,
    )
    revision = run(["git", "rev-parse", "HEAD"], cwd=root).decode().strip()
    epoch = int(run(["git", "show", "-s", "--format=%ct", "HEAD"], cwd=root))
    toolchain = "1.98.0"
    compiler = run(["rustc", "+" + toolchain, "-Vv"]).decode()
    target = next(
        line[6:] for line in compiler.splitlines() if line.startswith("host: ")
    )
    archive = run(["git", "archive", "--format=tar", revision], cwd=root)
    payloads = []
    for _ in range(2):
        with tempfile.TemporaryDirectory(prefix="mesh-release-") as temporary:
            work = Path(temporary)
            source = work / "source"
            source.mkdir()
            with tarfile.open(fileobj=io.BytesIO(archive)) as tar:
                for member in tar.getmembers():
                    path = Path(member.name)
                    if (
                        path.is_absolute()
                        or ".." in path.parts
                        or member.issym()
                        or member.islnk()
                    ):
                        raise RuntimeError("unsupported source archive path")
                    if member.name in {"AGENTS.md", "ROADMAP.md"}:
                        raise RuntimeError("local-only file tracked in release source")
                    if not (member.isdir() or member.isfile()):
                        raise RuntimeError("unsupported source archive member")
                tar.extractall(source, filter="data")
            env = dict(
                os.environ,
                CARGO_INCREMENTAL="0",
                SOURCE_DATE_EPOCH=str(epoch),
                TZ="UTC",
                CARGO_TARGET_DIR=str(work / "target"),
            )
            env.pop("RUSTC_WRAPPER", None)
            env.pop("CARGO_ENCODED_RUSTFLAGS", None)
            env["RUSTFLAGS"] = (
                f"--remap-path-prefix={work}=/meshcompute --remap-path-prefix={Path.home() / '.cargo'}=/cargo"
            )
            subprocess.run(
                [
                    "cargo",
                    "+" + toolchain,
                    "build",
                    "--frozen",
                    "--release",
                    "--target",
                    target,
                    "-p",
                    "mesh",
                    "-p",
                    "mesh-worker",
                ],
                cwd=source,
                env=env,
                check=True,
            )
            payloads.append(
                {
                    name: (work / "target" / target / "release" / name).read_bytes()
                    for name in ["mesh", "mesh-worker"]
                }
            )
    if payloads[0] != payloads[1]:
        raise RuntimeError("independent release builds differ; refusing to package")
    args.output.mkdir(mode=0o700, parents=True, exist_ok=False)
    name = f"mesh-{revision[:12]}-{target}.tar.gz"
    metadata = json.dumps(
        {
            "revision": revision,
            "target": target,
            "rustc": compiler,
            "source_date_epoch": epoch,
            "reproducible_builds": 2,
        },
        sort_keys=True,
    ).encode()
    with (args.output / name).open("wb") as output:
        with gzip.GzipFile(
            fileobj=output, mode="wb", filename="", mtime=epoch
        ) as compressed:
            with tarfile.open(fileobj=compressed, mode="w") as tar:
                for filename, data in sorted(
                    dict(payloads[0], **{"build.json": metadata}).items()
                ):
                    info = tarfile.TarInfo(filename)
                    info.size, info.mtime, info.mode = (
                        len(data),
                        epoch,
                        0o755 if filename != "build.json" else 0o644,
                    )
                    tar.addfile(info, io.BytesIO(data))
    checksums = args.output / "SHA256SUMS"
    checksums.write_text(
        hashlib.sha256((args.output / name).read_bytes()).hexdigest()
        + "  "
        + name
        + "\n"
    )
    if args.signing_key:
        subprocess.run(
            [
                "ssh-keygen",
                "-Y",
                "sign",
                "-n",
                "meshcompute-releases",
                "-f",
                str(args.signing_key.resolve()),
                str(checksums),
            ],
            check=True,
        )
    print(args.output.resolve())


if __name__ == "__main__":
    main()
