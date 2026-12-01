import asyncio
import json
import sys
import time
from meshcompute import _native
from meshcompute._core import Request, invoke

op, size, count = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
payload = bytes([42]) * size
async_mode = op == "async-echo"


def run():
    if op == "version":
        return _native.version()
    metadata, data = invoke(0, "echo", data=payload)
    assert len(data) == size


async def run_async():
    with Request(0, "echo", data=payload) as request:
        metadata, data = await request
    assert len(data) == size


async def async_bench():
    for _ in range(32):
        await run_async()
    samples = []
    for _ in range(7):
        start = time.perf_counter_ns()
        for _ in range(count):
            await run_async()
        samples.append((time.perf_counter_ns() - start) / count)
    return samples


if async_mode:
    samples = asyncio.run(async_bench())
else:
    for _ in range(32):
        run()
    samples = []
    for _ in range(7):
        start = time.perf_counter_ns()
        for _ in range(count):
            run()
        samples.append((time.perf_counter_ns() - start) / count)
print(
    json.dumps(
        {
            "language": "python-pyo3-async" if async_mode else "python-pyo3",
            "operation": "echo" if async_mode else op,
            "bytes": size,
            "iterations": count,
            "batch_mean_ns": samples,
        }
    )
)
