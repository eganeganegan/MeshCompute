"""Explicit deployed entry-point runner. Never reads pickle/cloudpickle/dill."""

import argparse
import hashlib
import importlib
import importlib.metadata
import json
import math
import os
from pathlib import Path
import sys

from ._core import invoke

LIMIT = 16 * 1024 * 1024


def _read(path):
    with open(path, "rb") as stream:
        value = stream.read(LIMIT + 1)
    if len(value) > LIMIT:
        raise ValueError("JSON/deployment file exceeds 16 MiB")
    return value


def _constant(value):
    raise ValueError(f"nonfinite JSON number {value}")


def _validate(value, depth=0):
    if depth > 64:
        raise ValueError("JSON nesting exceeds 64")
    if value is None or isinstance(value, (bool, str)):
        return
    if isinstance(value, int):
        if not -(2**63) <= value < 2**63:
            raise ValueError("JSON integer exceeds portable 64-bit range")
    elif isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError("nonfinite JSON number")
    elif isinstance(value, list):
        for item in value:
            _validate(item, depth + 1)
    elif isinstance(value, dict):
        for key, item in value.items():
            if not isinstance(key, str):
                raise ValueError("JSON object keys must be strings")
            _validate(item, depth + 1)
    else:
        raise TypeError("remote inputs/results must be plain JSON values")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for field in ["manifest", "digest", "operation", "input", "output"]:
        parser.add_argument("--" + field, required=True)
    args = parser.parse_args()
    raw = _read(args.manifest)
    if hashlib.sha256(raw).hexdigest() != args.digest:
        raise ValueError("deployment manifest digest mismatch")
    manifest = json.loads(raw, parse_constant=_constant)
    if manifest["version"] != 1:
        raise ValueError("unsupported deployment version")
    if manifest["python"] != f"{sys.version_info.major}.{sys.version_info.minor}":
        raise ValueError("deployment Python version mismatch")
    for name, version in manifest["distributions"].items():
        if importlib.metadata.version(name) != version:
            raise ValueError(f"deployment distribution mismatch: {name}")
    for name, digest in manifest["files"].items():
        if hashlib.sha256(_read(name)).hexdigest() != digest:
            raise ValueError(f"deployment file changed: {name}")
    reference = manifest["operations"].get(args.operation)
    if reference is None:
        raise ValueError("operation is not approved by this deployment")
    value = json.loads(
        invoke(0, "json_data", data=_read(args.input))[1], parse_constant=_constant
    )
    _validate(value)
    slots = max(1, int(os.environ.get("MESH_CPU_SLOTS", "1")))
    for name in [
        "OPENBLAS_NUM_THREADS",
        "OMP_NUM_THREADS",
        "MKL_NUM_THREADS",
        "VECLIB_MAXIMUM_THREADS",
        "BLIS_NUM_THREADS",
    ]:
        os.environ[name] = str(slots)
    module, _, qualified = reference.partition(":")
    function = importlib.import_module(module)
    for field in qualified.split("."):
        function = getattr(function, field)
    result = function(value)
    _validate(result)
    data = json.dumps(result, allow_nan=False, separators=(",", ":")).encode("utf-8")
    if len(data) > LIMIT:
        raise ValueError("result JSON exceeds 16 MiB")
    Path(args.output).write_bytes(invoke(0, "json_data", data=data)[1])


if __name__ == "__main__":
    main()
