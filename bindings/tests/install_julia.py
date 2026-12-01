#!/usr/bin/env python3
"""Install a specific official Julia binary into a task-owned directory with SHA-256 verification."""

import argparse
import hashlib
import json
from pathlib import Path
import platform
import subprocess
import tempfile
import urllib.request
import urllib.parse


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--version", default="1.10.14")
    p.add_argument("--directory", type=Path, required=True)
    args = p.parse_args()
    versions = json.load(
        urllib.request.urlopen(
            "https://julialang-s3.julialang.org/bin/versions.json", timeout=60
        )
    )
    osname = {"Darwin": "mac", "Linux": "linux"}[platform.system()]
    arch = {"arm64": "aarch64", "aarch64": "aarch64", "x86_64": "x86_64"}[
        platform.machine()
    ]
    candidates = [
        f
        for f in versions[args.version]["files"]
        if f.get("os") == osname
        and f.get("arch") == arch
        and f.get("extension") == "tar.gz"
        and ("musl" not in f["url"])
    ]
    if len(candidates) != 1:
        raise RuntimeError(f"ambiguous/unsupported Julia binary: {candidates}")
    item = candidates[0]
    if urllib.parse.urlparse(item["url"]).hostname != "julialang-s3.julialang.org":
        raise RuntimeError("unexpected binary origin")
    args.directory.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="mesh-julia-download-") as temporary:
        archive = Path(temporary) / "julia.tar.gz"
        with (
            urllib.request.urlopen(item["url"], timeout=180) as response,
            archive.open("wb") as output,
        ):
            while chunk := response.read(1024 * 1024):
                output.write(chunk)
        digest = hashlib.sha256(archive.read_bytes()).hexdigest()
        if digest != item["sha256"]:
            raise RuntimeError("Julia download checksum mismatch")
        subprocess.run(
            ["tar", "-xzf", str(archive), "-C", str(args.directory)], check=True
        )
    paths = list(args.directory.glob("**/bin/julia"))
    if not paths:
        raise RuntimeError("Julia executable not found")
    print(
        json.dumps(
            {
                "version": args.version,
                "url": item["url"],
                "sha256": digest,
                "executable": str(paths[0].resolve()),
            }
        )
    )


if __name__ == "__main__":
    main()
