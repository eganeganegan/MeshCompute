from __future__ import annotations
import asyncio
import hashlib
import os
import json
from pathlib import Path
from ._core import Handle, Request, MeshError, ProtocolError, invoke


class RemoteTaskError(MeshError):
    def __init__(self, job, logs=None):
        super().__init__(
            8, f"job {job['id']} ended in state {job['state']}: {job.get('reason', '')}"
        )
        self.job, self.logs = job, logs


class BatchError(MeshError):
    def __init__(self, results):
        super().__init__(8, "one or more job-array elements failed; inspect .results")
        self.results = results


class TaskFuture:
    def __init__(self, cluster, job, output=None):
        self.cluster, self.id, self.output = cluster, job["id"], output

    def status(self):
        return self.cluster._invoke("job", id=self.id)[0]

    def done(self):
        return self.status()["state"] in {"succeeded", "failed", "cancelled", "lost"}

    def cancel(self):
        return self.cluster._invoke("cancel_job", id=self.id)[0]

    def logs(self):
        value = self.cluster._invoke("logs", id=self.id)[0]
        return {
            **value,
            "stdout": bytes(value["stdout"]),
            "stderr": bytes(value["stderr"]),
        }

    def _finish(self, job):
        if job["state"] != "succeeded":
            try:
                logs = self.logs()
            except MeshError:
                logs = None
            raise RemoteTaskError(job, logs)
        if self.output is None:
            return job
        entry = next((x for x in job["outputs"] if x["path"] == self.output), None)
        if entry is None:
            raise ProtocolError(2, f"job did not publish {self.output}")
        return json.loads(self.cluster.artifacts.get_bytes(entry["artifact"]["digest"]))

    def result(self, timeout=600):
        if timeout <= 0:
            raise ValueError("timeout must be positive")
        with self.cluster._request(
            "wait_job",
            id=self.id,
            timeout_ms=int(timeout * 1000),
            deadline_ms=int(timeout * 1000) + 1000,
        ) as request:
            job, _ = request.result(timeout + 1)
        return self._finish(job)

    async def wait(self, timeout=600):
        if timeout <= 0:
            raise ValueError("timeout must be positive")
        with self.cluster._request(
            "wait_job",
            id=self.id,
            timeout_ms=int(timeout * 1000),
            deadline_ms=int(timeout * 1000) + 1000,
        ) as request:
            job, _ = await request
        if job["state"] != "succeeded":
            try:
                with self.cluster._request("logs", id=self.id) as request:
                    logs, _ = await request
                logs = {
                    **logs,
                    "stdout": bytes(logs["stdout"]),
                    "stderr": bytes(logs["stderr"]),
                }
            except MeshError:
                logs = None
            raise RemoteTaskError(job, logs)
        if self.output is None:
            return job
        entry = next((x for x in job["outputs"] if x["path"] == self.output), None)
        if entry is None:
            raise ProtocolError(2, f"job did not publish {self.output}")
        with self.cluster._request(
            "get_bytes", digest=entry["artifact"]["digest"]
        ) as request:
            _, data = await request
        return json.loads(data)

    def __await__(self):
        return self.wait().__await__()


class JobArray:
    def __init__(self, futures):
        self.futures = tuple(futures)

    def __len__(self):
        return len(self.futures)

    def __iter__(self):
        return iter(self.futures)

    def __getitem__(self, index):
        return self.futures[index]

    def cancel(self):
        return [
            future.cancel() for future in self.futures if isinstance(future, TaskFuture)
        ]

    def gather(self, timeout=600, return_exceptions=False):
        results = []
        for future in self.futures:
            try:
                if isinstance(future, Exception):
                    raise future
                results.append(future.result(timeout))
            except Exception as error:
                results.append(error)
        if not return_exceptions and any(isinstance(x, Exception) for x in results):
            raise BatchError(results)
        return results

    async def wait(self, timeout=600, return_exceptions=False):
        async def one(future):
            if isinstance(future, Exception):
                raise future
            return await future.wait(timeout)

        results = await asyncio.gather(
            *(one(x) for x in self.futures), return_exceptions=True
        )
        if not return_exceptions and any(isinstance(x, BaseException) for x in results):
            raise BatchError(results)
        return results

    def __await__(self):
        return self.wait().__await__()


class Artifacts:
    def __init__(self, cluster):
        self.cluster = cluster

    def put(self, path, kind="input"):
        return self.cluster._invoke("put", path=str(path), kind=kind)[0]

    def put_bytes(self, data, kind="input"):
        return self.cluster._invoke("put_bytes", data=bytes(data), kind=kind)[0]

    def get(self, digest, path):
        return self.cluster._invoke("get", digest=digest, path=str(path))[0]

    def get_bytes(self, digest):
        return self.cluster._invoke("get_bytes", digest=digest)[1]


class WorkflowFuture:
    def __init__(self, request):
        self.request = request

    def result(self, timeout=None):
        return self.request.result(timeout)[0]

    async def wait(self):
        return (await self.request)[0]

    def __await__(self):
        return self.wait().__await__()

    def cancel(self):
        self.request.cancel()

    def close(self):
        self.request.close()


class Cluster(Handle):
    def __init__(self, handle):
        super().__init__(handle)
        self.artifacts = Artifacts(self)

    def _request(self, operation, data=b"", **fields):
        return Request(self.handle, operation, data, **fields)

    def _invoke(self, operation, data=b"", **fields):
        return invoke(self.handle, operation, data, **fields)

    def workers(self):
        return self._invoke("workers")[0]["workers"]

    def features(self):
        return self._invoke("features")[0]

    def submit(
        self,
        argv,
        *,
        resources=None,
        platform=None,
        inputs=(),
        outputs=(),
        max_attempts=1,
        request_id=None,
    ):
        task = {
            "argv": list(argv),
            "resources": resources or {},
            "platform": platform,
            "inputs": list(inputs),
            "outputs": list(outputs),
            "max_attempts": max_attempts,
            "request_id": request_id,
        }
        job = self._invoke("submit", task=task)[0]["job"]
        return TaskFuture(self, job)

    async def submit_async(self, argv, **options):
        task = {"argv": list(argv), **options}
        with self._request("submit", task=task) as request:
            value, _ = await request
        return TaskFuture(self, value["job"])

    def attach(self, job_id, output=None):
        return TaskFuture(self, {"id": job_id}, output)

    def job_array(self, tasks, *, array_id=None, output=None):
        tasks = list(tasks)
        if len(tasks) > 10000:
            raise ValueError("job array exceeds 10000 elements")
        array_id = array_id or os.urandom(16).hex()
        prepared = []
        for index, task in enumerate(tasks):
            if not isinstance(task, dict):
                raise TypeError("job-array tasks must be declarative dictionaries")
            prepared.append(
                {
                    **task,
                    "request_id": task.get("request_id")
                    or hashlib.sha256(f"{array_id}:{index}".encode())
                    .digest()[:16]
                    .hex(),
                }
            )
        records = self._invoke("submit_many", tasks=prepared)[0]["jobs"]
        result = JobArray(
            [
                MeshError(8, r["error"])
                if "error" in r
                else TaskFuture(self, r["job"], output)
                for r in records
            ]
        )
        result.array_id = array_id
        return result

    def map(self, operation, inputs, *, resources=None, array_id=None):
        from .deployment import Operation

        if not isinstance(operation, Operation):
            raise TypeError(
                "map requires an explicit Deployment.operation; Python functions, closures and pickle payloads are not deployed automatically"
            )
        from itertools import islice

        values = list(islice(inputs, 10001))
        if len(values) > 10000:
            raise ValueError("map exceeds 10000 elements; submit explicit batches")
        tasks = [operation.task(self, value, resources) for value in values]
        return self.job_array(tasks, array_id=array_id, output="mesh-result.json")

    async def map_async(self, operation, inputs, **options):
        # Preparing JSON and artifact uploads uses a Python thread; native waits release the GIL.
        return await asyncio.to_thread(self.map, operation, inputs, **options)

    def workflow(
        self, workflow, *, checkpoint, source_path=None, concurrency=16, timeout=3600
    ):
        if isinstance(workflow, (str, Path)):
            path = Path(workflow).resolve()
            value = json.loads(path.read_text())
        elif isinstance(workflow, dict):
            value = workflow
            path = Path(source_path or "./workflow.json").resolve()
        else:
            raise TypeError("workflow must be a JSON path or a declarative dictionary")
        return WorkflowFuture(
            self._request(
                "workflow",
                request={
                    "workflow": value,
                    "source_path": str(path),
                    "checkpoint": str(Path(checkpoint).resolve()),
                    "concurrency": concurrency,
                    "timeout_ms": int(timeout * 1000),
                },
                deadline_ms=int(timeout * 1000) + 1000,
            )
        )


def connect(endpoint="localhost:50051", *, token=None, ca=None, rpc_timeout=5):
    metadata, _ = invoke(
        0,
        "connect",
        config={
            "endpoint": endpoint,
            "token": token,
            "ca": None if ca is None else str(ca),
            "rpc_timeout_ms": int(rpc_timeout * 1000),
        },
    )
    return Cluster(metadata["handle"])


async def connect_async(endpoint="localhost:50051", **options):
    return await asyncio.to_thread(connect, endpoint, **options)
