"""Run against the native controller/worker fixture started by run.py."""

import asyncio
import hashlib
import json
import os
import sys
import tempfile
import time
import unittest
from pathlib import Path

import meshcompute as mesh
from meshcompute._core import Request, invoke

ENDPOINT = os.environ.get("MESH_TEST_ENDPOINT")


class ClientTests(unittest.TestCase):
    def setUp(self):
        self.cluster = mesh.connect(ENDPOINT)

    def tearDown(self):
        self.cluster.close()

    def test_discovery_tasks_futures_and_replays(self):
        self.assertTrue(any(w["online"] for w in self.cluster.workers()))
        task = self.cluster.submit(
            ["/bin/echo", "python-binding"], resources={"cpus": 1}, request_id="a1" * 16
        )
        result = task.result(20)
        self.assertEqual(result["state"], "succeeded")
        self.assertIn(b"python-binding", task.logs()["stdout"])
        replay = self.cluster.submit(
            ["/bin/echo", "python-binding"], resources={"cpus": 1}, request_id="a1" * 16
        )
        self.assertEqual(task.id, replay.id)
        with self.assertRaises(mesh.MeshError):
            self.cluster.submit(["/usr/bin/false"], request_id="a1" * 16)
        with self.assertRaises(mesh.RemoteTaskError):
            self.cluster.submit(["/bin/sh", "-c", "echo expected >&2; exit 7"]).result(
                20
            )
        sleep = self.cluster.submit(["/bin/sleep", "30"])
        with self.assertRaises(TimeoutError):
            sleep.result(0.02)
        sleep.cancel()
        with self.assertRaises(mesh.RemoteTaskError):
            sleep.result(20)

    def test_artifacts_and_job_array_partial_results(self):
        payload = b"portable artifact\0" * 30000
        a = self.cluster.artifacts.put_bytes(payload)
        self.assertEqual(self.cluster.artifacts.get_bytes(a["digest"]), payload)
        with tempfile.TemporaryDirectory() as d:
            p = Path(d) / "value"
            self.cluster.artifacts.get(a["digest"], p)
            self.assertEqual(p.read_bytes(), payload)
        jobs = self.cluster.job_array(
            [{"argv": ["/usr/bin/true"]}, {"argv": ["/usr/bin/false"]}],
            array_id="fixed-array",
        )
        values = jobs.gather(20, return_exceptions=True)
        self.assertEqual(values[0]["state"], "succeeded")
        self.assertIsInstance(values[1], mesh.RemoteTaskError)
        with self.assertRaises(mesh.BatchError):
            jobs.gather(20)

    def test_async_execution_yields_event_loop(self):
        async def run():
            ticks = 0
            stop = False

            async def ticker():
                nonlocal ticks
                while not stop:
                    ticks += 1
                    await asyncio.sleep(0.005)

            t = asyncio.create_task(ticker())
            job = await self.cluster.submit_async(["/bin/sleep", ".1"])
            result = await job
            stop = True
            await t
            self.assertEqual(result["state"], "succeeded")
            self.assertGreater(ticks, 2)
            values = await self.cluster.job_array(
                [{"argv": ["/usr/bin/true"]}, {"argv": ["/usr/bin/true"]}]
            )
            self.assertEqual(len(values), 2)

        asyncio.run(run())

    def test_explicit_deployment_and_no_implicit_serialization(self):
        with self.assertRaises(TypeError):
            self.cluster.map(lambda x: x, [1, 2])
        manifest = Path(os.environ["MESH_TEST_DEPLOYMENT"])
        deployment = mesh.Deployment(
            sys.executable,
            str(manifest),
            hashlib.sha256(manifest.read_bytes()).hexdigest(),
        )
        result = self.cluster.map(
            deployment.operation("square"),
            [2, 3, 4],
            resources={"cpus": 1},
            array_id="python-map",
        ).gather(20)
        self.assertEqual(result, [4, 9, 16])
        bad = mesh.Deployment(sys.executable, str(manifest), "0" * 64)
        with self.assertRaises(mesh.BatchError):
            self.cluster.map(bad.operation("square"), [2]).gather(20)
        with self.assertRaises(mesh.BatchError):
            self.cluster.map(deployment.operation("not-approved"), [2]).gather(20)

    def test_workflow_dependencies_artifacts_and_resume(self):
        spec = {
            "version": "1",
            "name": "binding-workflow",
            "tasks": {
                "produce": {
                    "command": ["/bin/sh", "-c", "printf science > ${output.value}"],
                    "outputs": {"value": "value.txt"},
                },
                "consume": {
                    "command": [
                        "/bin/sh",
                        "-c",
                        "cat ${input.source.txt} > ${output.result}",
                    ],
                    "inputs": {"source.txt": "task:produce:value"},
                    "outputs": {"result": "result.txt"},
                },
            },
        }
        with tempfile.TemporaryDirectory() as d:
            checkpoint = Path(d) / "state.json"
            result = self.cluster.workflow(spec, checkpoint=checkpoint).result(30)
            self.assertEqual(result["status"], "succeeded")
            output = result["tasks"]["consume"]["outputs"][0]["artifact"]["digest"]
            self.assertEqual(self.cluster.artifacts.get_bytes(output), b"science")
            again = self.cluster.workflow(spec, checkpoint=checkpoint).result(30)
            self.assertEqual(
                result["tasks"]["produce"]["id"], again["tasks"]["produce"]["id"]
            )

    def test_workflow_cancellation_confirms_remote_terminal_state(self):
        spec = {
            "version": "1",
            "name": "cancel-binding",
            "tasks": {
                "slow": {"command": ["/bin/sleep", "30"]},
                "after": {"command": ["/usr/bin/true"], "dependencies": ["slow"]},
            },
        }
        with tempfile.TemporaryDirectory() as d:
            checkpoint = Path(d) / "state.json"
            future = self.cluster.workflow(spec, checkpoint=checkpoint, concurrency=1)
            deadline = time.monotonic() + 10
            while time.monotonic() < deadline:
                if checkpoint.exists() and json.loads(checkpoint.read_text())["jobs"]:
                    break
                time.sleep(0.02)
            else:
                self.fail("workflow did not submit its first task")
            future.cancel()
            result = future.result(20)
            self.assertEqual(result["status"], "cancelled")
            self.assertNotIn("after", result["tasks"])
            self.assertIn(result["tasks"]["slow"]["state"], {"cancelled", "succeeded"})
            resumed = self.cluster.workflow(spec, checkpoint=checkpoint).result(20)
            self.assertEqual(resumed["status"], "cancelled")

    def test_json_data_rejects_lossy_integers(self):
        for value in [-(2**63), 2**63 - 1, {"array": [1, None, 2.5]}]:
            _, data = invoke(0, "json_data", data=json.dumps(value).encode())
            self.assertEqual(json.loads(data), value)
        for value in [2**63, -(2**63) - 1, float("nan")]:
            with self.assertRaises(mesh.ProtocolError):
                invoke(0, "json_data", data=json.dumps(value).encode())

    def test_schema_errors_auth_and_released_handles(self):
        with self.assertRaises(mesh.AuthenticationError):
            mesh.connect(ENDPOINT, token="0" * 64)
        with self.assertRaises(mesh.ProtocolError):
            mesh.connect("http://192.0.2.1:50051")
        with self.assertRaises(mesh.ProtocolError):
            invoke(0, "version", surprise=1)
        request = Request(0, "echo", b"buffer")
        self.assertEqual(request.result()[1], b"buffer")
        request.close()
        with self.assertRaises(mesh.ProtocolError):
            _ = request.handle


if len(sys.argv) > 1 and sys.argv[1] == "--group":
    import struct

    config = json.loads(Path(sys.argv[2]).read_text())["config"]
    rank = int(sys.argv[3])
    g = mesh.group(
        config["manifest"],
        rank,
        token=config["token"],
        capacity=config["capacity"],
        tls=config.get("tls"),
    )
    if rank == 0:
        with g.send_async(1, 4001, mesh.Tensor.floats([42])) as request:
            request.result()
    else:
        assert struct.unpack("<d", g.receive(0, 4001).data) == (42.0,)
    if config.get("raw_collective"):
        g.barrier()
        reduction = g.collective(
            {
                "operation": "all-reduce",
                "reduction": "sum",
                "algorithm": "recursive-doubling",
            },
            [mesh.Tensor.floats([rank + 1, (rank + 1) * 2], precision="f32")],
        )
        assert struct.unpack("<ff", reduction[0].data) == (3.0, 6.0)
    a = g.from_local([rank * 2 + 1, rank * 2 + 2], (2, 2))
    t = a.T
    assert t.gather(numpy=False) == [1.0, 3.0, 2.0, 4.0]
    a.close()
    t.close()
    g.finish()
    print("group-ok")
elif __name__ == "__main__":
    unittest.main()
