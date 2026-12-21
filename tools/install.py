"""Install a local release authenticated by an independently supplied SSH signer."""

import argparse
import hashlib
import io
import json
import os
import platform
import re
import shutil
import subprocess
import tarfile
import tempfile
from pathlib import Path


def target():
    arch = {"arm64": "aarch64", "amd64": "x86_64"}.get(
        platform.machine().lower(), platform.machine().lower()
    )
    if platform.system() == "Darwin" and arch == "aarch64":
        return "aarch64-apple-darwin"
    if platform.system() == "Linux" and arch in ("aarch64", "x86_64"):
        return arch + "-unknown-linux-gnu"
    raise ValueError("unsupported release host")


def install(root, signers, dest):
    sums = (root / "SHA256SUMS").read_bytes()
    subprocess.run(
        [
            "ssh-keygen",
            "-Y",
            "verify",
            "-f",
            signers,
            "-I",
            "mesh-release",
            "-n",
            "meshcompute-releases",
            "-s",
            root / "SHA256SUMS.sig",
        ],
        input=sums,
        check=True,
    )
    match = re.fullmatch(
        r"([a-f0-9]{64})  (mesh-[a-f0-9]{12}-" + target() + r"\.tar\.gz)\n",
        sums.decode(),
    )
    if not match:
        raise ValueError("unexpected release or platform")
    data = (root / match[2]).read_bytes()
    if hashlib.sha256(data).hexdigest() != match[1]:
        raise ValueError("checksum mismatch")
    with tarfile.open(fileobj=io.BytesIO(data)) as archive:
        if sorted(archive.getnames()) != [
            "build.json",
            "mesh",
            "mesh-worker",
        ] or not all(m.isfile() for m in archive):
            raise ValueError("invalid release contents")
        if json.load(archive.extractfile("build.json"))["target"] != target():
            raise ValueError("wrong target")
        dest.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=dest) as temp:
            for name in ("mesh", "mesh-worker"):
                path = Path(temp) / name
                path.write_bytes(archive.extractfile(name).read())
                path.chmod(0o755)
            for path in Path(temp).iterdir():
                os.replace(path, dest / path.name)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--source", action="store_true", help="build from this trusted checkout"
    )
    parser.add_argument("release", type=Path, nargs="?")
    parser.add_argument("signers", type=Path, nargs="?")
    parser.add_argument("--bin", type=Path, default=Path.home() / ".local/bin")
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[1]
    if args.source and not (args.release or args.signers):
        target()
        subprocess.run(
            [
                "cargo",
                "build",
                "--locked",
                "--release",
                "-p",
                "mesh",
                "-p",
                "mesh-worker",
                "--target-dir",
                root / "target",
            ],
            cwd=root,
            check=True,
        )
        args.bin.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=args.bin) as d:
            for name in ("mesh", "mesh-worker"):
                shutil.copy2(root / "target/release" / name, Path(d) / name)
                os.replace(Path(d) / name, args.bin / name)
    elif args.release and args.signers and not args.source:
        install(args.release, args.signers, args.bin)
    else:
        parser.error("choose --source or RELEASE_DIRECTORY ALLOWED_SIGNERS")
    print("Installed mesh and mesh-worker in", args.bin)
