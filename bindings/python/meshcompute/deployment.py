"""Approved entry points in a preinstalled, hash-described Python environment."""

from dataclasses import dataclass
from pathlib import Path
import hashlib
import importlib.metadata
import importlib.util
import sys
from ._core import encode, invoke


@dataclass(frozen=True)
class Deployment:
    interpreter: str
    manifest: str
    digest: str
    platform: dict | None = None

    def __post_init__(self):
        if (
            not Path(self.interpreter).is_absolute()
            or not Path(self.manifest).is_absolute()
        ):
            raise ValueError(
                "deployment interpreter and manifest must be absolute worker paths"
            )
        if len(self.digest) != 64 or any(
            c not in "0123456789abcdef" for c in self.digest
        ):
            raise ValueError("deployment digest must be a lowercase SHA-256 hex string")

    def operation(self, name):
        return Operation(self, name)


@dataclass(frozen=True)
class Operation:
    deployment: Deployment
    name: str

    def task(self, cluster, value, resources=None):
        data = invoke(0, "json_data", data=encode(value))[1]
        artifact = cluster.artifacts.put_bytes(data)
        d = self.deployment
        return {
            "argv": [
                d.interpreter,
                "-I",
                "-m",
                "meshcompute.worker",
                "--manifest",
                d.manifest,
                "--digest",
                d.digest,
                "--operation",
                self.name,
                "--input",
                "mesh-input.json",
                "--output",
                "mesh-result.json",
            ],
            "platform": d.platform,
            "resources": resources or {},
            "inputs": [
                {"artifact": artifact, "path": "mesh-input.json", "executable": False}
            ],
            "outputs": [{"path": "mesh-result.json", "kind": "output"}],
        }


def write_manifest(path, operations, *, distributions, lockfile):
    """An explicit operator action. It imports no serialized objects or remote code."""
    versions = {name: importlib.metadata.version(name) for name in distributions}
    files = {}
    for reference in operations.values():
        module, separator, qualified = reference.partition(":")
        if not separator or not qualified or "<" in qualified:
            raise ValueError("entry points use installed.module:qualified_function")
        spec = importlib.util.find_spec(module)
        if spec is None or spec.origin is None:
            raise ValueError(f"missing installed module {module}")
        source = Path(spec.origin).resolve()
        files[str(source)] = hashlib.sha256(source.read_bytes()).hexdigest()
    lock = Path(lockfile).resolve()
    files[str(lock)] = hashlib.sha256(lock.read_bytes()).hexdigest()
    platform = invoke(0, "version")[0]["platform"]
    value = {
        "version": 1,
        "platform": platform,
        "python": f"{sys.version_info.major}.{sys.version_info.minor}",
        "operations": operations,
        "distributions": versions,
        "files": files,
        "lock_sha256": files[str(lock)],
    }
    data = encode(value)
    Path(path).write_bytes(data)
    return Deployment(
        str(Path(sys.executable).absolute()),
        str(Path(path).resolve()),
        hashlib.sha256(data).hexdigest(),
        platform,
    )
