"""Collective arrays. Every rank participates in the same operation order."""

from __future__ import annotations
from array import array
import math
import sys
from ._core import Handle, Request, invoke

_DTYPES = {"f64": "d", "f32": "f", "mixed": "f"}


def pack(values, precision):
    if precision not in _DTYPES:
        raise ValueError("precision must be f64, f32 or mixed")
    try:
        import numpy as np
    except ImportError:
        np = None
    if np is not None and isinstance(values, np.ndarray):
        dtype = "<f8" if precision == "f64" else "<f4"
        return np.ascontiguousarray(values, dtype=dtype).tobytes(order="C")
    data = array(_DTYPES[precision], values)
    if sys.byteorder != "little":
        data.byteswap()
    return data.tobytes()


def unpack(data, precision, shape=None, numpy=True):
    if numpy:
        try:
            import numpy as np

            value = np.frombuffer(
                data, dtype="<f8" if precision == "f64" else "<f4"
            ).copy()
            return value.reshape(tuple(shape)) if shape is not None else value
        except ImportError:
            pass
    value = array(_DTYPES[precision])
    value.frombytes(data)
    if sys.byteorder != "little":
        value.byteswap()
    return value.tolist()


class Tensor:
    def __init__(self, layout, data):
        self.layout, self.data = layout, bytes(data)

    @classmethod
    def floats(cls, values, precision="f64", shape=None):
        data = pack(values, precision)
        return cls(
            {
                "dtype": "f64" if precision == "f64" else "f32",
                "shape": list(shape or [len(data) // (8 if precision == "f64" else 4)]),
            },
            data,
        )

    def numpy(self):
        import numpy as np

        names = {
            "i8": "i1",
            "u8": "u1",
            "i16": "<i2",
            "u16": "<u2",
            "i32": "<i4",
            "u32": "<u4",
            "i64": "<i8",
            "u64": "<u8",
            "f32": "<f4",
            "f64": "<f8",
        }
        return (
            np.frombuffer(self.data, dtype=names[self.layout["dtype"]])
            .copy()
            .reshape(self.layout["shape"])
        )


class Group(Handle):
    def __init__(self, handle, metadata):
        super().__init__(handle)
        self.rank, self.size = metadata["rank"], metadata["size"]
        self.capacities = metadata["capacities"]
        self.backend = metadata["backend"]

    def _request(self, operation, data=b"", **fields):
        return Request(self.handle, operation, data, **fields)

    def from_local(
        self, values, shape, *, precision="f64", axis=0, tile=None, plan=None
    ):
        metadata, _ = invoke(
            self.handle,
            "array_create",
            data=pack(values, precision),
            shape=list(shape),
            precision=precision,
            axis=axis,
            tile=tile,
            plan=plan,
        )
        return DistributedArray(self, metadata)

    def full(self, shape, value, *, precision="f64", axis=0):
        metadata, _ = invoke(
            self.handle,
            "array_full",
            shape=list(shape),
            value=value,
            precision=precision,
            axis=axis,
        )
        return DistributedArray(self, metadata)

    def send_async(self, destination, tag, tensor):
        return self._request(
            "send", tensor.data, destination=destination, tag=tag, layout=tensor.layout
        )

    def receive_async(self, source, tag):
        return self._request("receive", source=source, tag=tag)

    def receive(self, source, tag):
        with self.receive_async(source, tag) as request:
            metadata, data = request.result()
        return Tensor(metadata["layouts"][0], data)

    def collective(self, operation, tensors=()):
        metadata, data = invoke(
            self.handle,
            "collective",
            data=b"".join(t.data for t in tensors),
            operation=operation,
            layouts=[t.layout for t in tensors],
        )
        out = []
        offset = 0
        widths = {
            "i8": 1,
            "u8": 1,
            "i16": 2,
            "u16": 2,
            "i32": 4,
            "u32": 4,
            "i64": 8,
            "u64": 8,
            "f32": 4,
            "f64": 8,
        }
        for layout in metadata["layouts"]:
            size = math.prod(layout["shape"]) * widths[layout["dtype"]]
            out.append(Tensor(layout, data[offset : offset + size]))
            offset += size
        return out

    def barrier(self):
        self.collective({"operation": "barrier"})

    def monte_carlo(self, samples, seed=7):
        return invoke(self.handle, "monte_carlo", samples=samples, seed=seed)[0]

    def finish(self):
        invoke(self.handle, "group_close")
        self.close()


class DistributedArray(Handle):
    def __init__(self, group, metadata):
        super().__init__(metadata["handle"])
        self.group, self.plan, self.precision = (
            group,
            metadata["plan"],
            metadata["precision"],
        )
        self.solver = metadata.get("solver")

    @property
    def shape(self):
        return tuple(self.plan["shape"])

    def _array(self, operation, **fields):
        return DistributedArray(self.group, invoke(self.handle, operation, **fields)[0])

    def gather(self, *, numpy=True):
        metadata, data = invoke(self.handle, "array_gather")
        return unpack(data, metadata["precision"], metadata["shape"], numpy)

    def local(self, *, numpy=True):
        metadata, data = invoke(self.handle, "array_local")
        offset = 0
        out = []
        for p in metadata["partitions"]:
            shard = self.plan["shards"][p["shard"]]
            count = math.prod(shard["shape"])
            size = count * (8 if self.precision == "f64" else 4)
            out.append(
                (
                    p["shard"],
                    unpack(
                        data[offset : offset + size],
                        self.precision,
                        shard["shape"],
                        numpy,
                    ),
                )
            )
            offset += size
        return out

    def info(self):
        return invoke(self.handle, "array_info")[0]

    def repartition(self, plan):
        return self._array("array_repartition", plan=plan)

    def astype(self, precision):
        return self._array("array_cast", precision=precision)

    def map(self, *operators):
        return self._array("array_map", operators=list(operators))

    def _other(self, other):
        if not isinstance(other, DistributedArray) or other.group is not self.group:
            raise ValueError("operand must belong to the same group")
        return other.handle

    def elementwise(self, other, operator):
        return self._array("array_binary", other=self._other(other), operator=operator)

    def __add__(self, other):
        return self.elementwise(other, "add")

    def __sub__(self, other):
        return self.elementwise(other, "subtract")

    def __mul__(self, other):
        return self.elementwise(other, "multiply")

    def __truediv__(self, other):
        return self.elementwise(other, "divide")

    def __matmul__(self, other):
        return self._array(
            "array_matvec" if len(other.shape) == 1 else "array_matmul",
            other=self._other(other),
        )

    def axpby(self, alpha, other, beta):
        return self._array(
            "array_axpby", other=self._other(other), alpha=alpha, beta=beta
        )

    def sum(self):
        return invoke(self.handle, "array_reduce", reduction="sum")[0]["value"]

    def norm(self, kind="l2"):
        return invoke(self.handle, "array_norm", norm=kind)[0]["value"]

    def dot(self, other):
        return invoke(self.handle, "array_dot", other=self._other(other))[0]["value"]

    def transpose(self, axes=None):
        return (
            self._array("array_transpose")
            if axes is None
            else self._array("array_permute", axes=list(axes))
        )

    @property
    def T(self):
        return self.transpose()

    def cg(self, rhs, **config):
        return self._array("cg", rhs=self._other(rhs), config=config)

    def jacobi(self, rhs, **config):
        return self._array("jacobi", rhs=self._other(rhs), config=config)

    def histogram(self, edges):
        return invoke(self.handle, "histogram", edges=list(edges))[0]

    def nbody(self, masses, *, g=1.0, softening=0.01):
        return self._array(
            "nbody", masses=self._other(masses), g=g, softening=softening
        )

    def __array__(self, *args, **kwargs):
        raise TypeError("use gather() explicitly; conversion performs a collective")


def group(
    manifest,
    rank,
    *,
    token,
    capacity=None,
    tuning=None,
    timeout=30,
    memory="host",
    tls=None,
):
    if isinstance(manifest, (str, bytes)):
        import json
        from pathlib import Path

        manifest = json.loads(Path(manifest).read_text())
    config = {
        "manifest": manifest,
        "rank": rank,
        "token": token,
        "capacity": capacity,
        "tuning": tuning or {},
        "timeout_ms": int(timeout * 1000),
        "memory": memory,
        "tls": tls,
    }
    metadata, _ = invoke(0, "group_join", config=config)
    return Group(metadata["handle"], metadata)
