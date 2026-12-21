"""Live isolated CLI smoke test. No network beyond loopback."""

import json
import os
import secrets
import subprocess
import tempfile
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BIN = ROOT / "target/debug/mesh"
DEMO = ROOT / "examples/personal"


class Personal(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.d = Path(tmp.name)
        self.env = dict(
            os.environ,
            MESH_HOME=str(self.d),
            MESH_WORKER_TOKEN=secrets.token_hex(32),
            MESH_OPERATOR_TOKEN=secrets.token_hex(32),
        )
        c = self.start(
            self.d,
            "controller",
            "start",
            "--listen",
            "127.0.0.1:0",
            "--lease-secs",
            "4",
        )
        self.env["MESH_CONTROLLER"] = c.stdout.readline().decode().strip()
        self.workers = {}
        for name in ("mac", "linux"):
            d = self.d / name
            d.mkdir()
            self.launch(name)
        self.wait(2)
        self.args = [
            "--array",
            *sorted((DEMO / "inputs").glob("*.dat")),
            "--",
            "mesh-demo",
            "{input}",
        ]

    def wait(self, n):
        for _ in range(100):
            if sum(w["online"] for w in self.cli("nodes")) == n:
                return
            time.sleep(0.1)
        self.fail("registration")

    def launch(self, name, extra=""):
        d = self.d / name
        demo = d / "mesh-demo"
        demo.write_text(
            (DEMO / "mesh-demo")
            .read_text()
            .replace("print(value * value)", extra + "\nprint(value * value)")
        )
        demo.chmod(0o700)
        self.workers[name] = self.start(
            d,
            "worker",
            "start",
            "--name",
            name,
            "--identity",
            "key",
            "--probe-executables",
            "mesh-demo",
            "--no-benchmark",
        )

    def start(self, d, *args):
        p = subprocess.Popen(
            [BIN, *args],
            cwd=d,
            stdout=subprocess.PIPE,
            env=dict(self.env, PATH=str(d) + ":" + os.environ["PATH"]),
        )

        def cleanup():
            p.terminate()
            p.wait(timeout=12)
            p.stdout.close()

        self.addCleanup(cleanup)
        return p

    def cli(self, *args, fail=False):
        p = subprocess.run(
            [BIN, *args],
            cwd=self.d,
            env=self.env,
            capture_output=True,
            timeout=55,
            check=False,
        )
        self.assertEqual(bool(p.returncode), fail, p.stderr.decode()[:1000])
        return json.loads(p.stdout) if p.stdout else p.stderr

    def test_files(self):
        files = []
        for name, value in (("first dir", "8"), ("second dir", "9")):
            file = self.d / name / "same name.dat"
            file.parent.mkdir()
            file.write_text(value)
            files.append(file)
        for name in self.workers:
            self.workers[name].terminate()
            self.workers[name].wait(timeout=8)
            self.launch(name, 'Path("result").write_text(str(value*value))')
        self.wait(2)
        args = [
            "--json",
            "--output",
            "result",
            "--array",
            *files,
            "--",
            "mesh-demo",
            "{input}",
        ]
        self.cli("verify", *args)
        result = self.cli("optimize", "--verified-only", *args)
        self.assertEqual(
            [Path(x["output"]).read_text() for x in result["items"]], ["64", "81"]
        )
        files[0].write_text("10")
        self.assertIn(
            b"mesh verify", self.cli("optimize", "--verified-only", *args, fail=True)
        )

    def test_loss(self):
        # A slow second copy is intentionally killed mid-job after verification.
        self.workers["linux"].terminate()
        self.workers["linux"].wait(timeout=8)
        self.launch("linux", "import time; time.sleep(2)")
        self.wait(2)
        self.cli("verify", "--samples", "1", "--json", *self.args)
        p = self.start(
            self.d,
            "optimize",
            "--verified-only",
            "--samples",
            "1",
            "--json",
            *self.args,
        )
        target = next(w["id"] for w in self.cli("nodes") if w["name"] == "linux")
        for _ in range(100):
            if any(
                j["worker_id"] == target and j["state"] == "running"
                for j in self.cli("jobs")
            ):
                self.workers["linux"].kill()
                break
            time.sleep(0.1)
        else:
            self.fail("no remote assignment")
        output, _ = p.communicate(timeout=35)
        self.assertEqual(p.returncode, 0)
        run = json.loads(output)
        self.assertEqual(run["failed"], 0)
        self.assertTrue(
            any(len(x["jobs"]) == 2 and x["worker"] != target for x in run["items"])
        )
        self.assertTrue(all(len(x["jobs"]) <= 2 for x in run["items"]))

    def test_live(self):
        args = self.args
        self.cli("optimize", "--json", "--verified-only", *args, fail=True)
        self.cli("optimize", "--json", "--dry-run", *args)
        self.assertFalse(self.cli("jobs"))
        self.cli("optimize", "--json", *args[:-2], "absent", "{input}", fail=True)
        cold = self.cli("optimize", "--json", *args)
        self.assertEqual(len(cold["counts"]), 2)
        self.assertEqual(
            [int(Path(x["output"]).read_text()) for x in cold["items"]],
            [1, 4, 9, 16, 25, 36],
        )
        self.assertEqual(len(self.cli("jobs")), 6)
        report = self.cli("verify", "--json", "--tolerance", "0.001", *args)
        self.assertEqual(len(report["sample"]), 6)
        warm = self.cli(
            "optimize", "--json", "--verified-only", "--tolerance", "0.001", *args
        )
        self.assertEqual(len(warm["counts"]), 1)
        self.assertTrue(next(iter(warm["counts"])).startswith("mac@"))
        self.assertTrue(
            any(w["capabilities"]["cache"]["cache_hits"] for w in self.cli("nodes"))
        )
        self.workers["linux"].terminate()
        self.workers["linux"].wait(timeout=8)
        self.launch("linux", "value+=1")
        self.wait(2)
        preview = self.cli(
            "optimize",
            "--dry-run",
            "--json",
            "--verified-only",
            "--tolerance",
            "0.001",
            *args,
        )
        self.assertTrue(preview["skipped"])
        bad = self.cli("verify", "--json", "--tolerance", "0.001", *args, fail=True)
        self.assertIn("FAIL", [r["status"] for r in bad["checks"].values()])


class Decisions(unittest.TestCase):
    def test_plan(self):
        import runpy

        api = runpy.run_path(str(ROOT / "crates/mesh/src/personal.py"))
        item = {"digest": "input", "size": 1000}
        mac = {"tag": "mac", "ms": 1000, "cache": {}, "slots": 1, "active": 0}
        other = dict(mac, tag="linux", ms=100)
        workers = {"a": mac, "b": other}

        def selected():
            return api["plan"](workers, [item] * 6, "a")[0]["selected"]

        self.assertIn("linux", selected())
        other["cache"] = {"bandwidth_bytes_per_second": 1}
        self.assertEqual(selected(), ["mac"])
        other["cache"]["artifacts"] = [item]
        self.assertIn("linux", selected())
        other["ms"] = 50000
        self.assertEqual(selected(), ["mac"])
        for invalid in (b"", b"nan", b"inf", b"1 2", b"bad"):
            with self.assertRaises(ValueError):
                api["compare"](b"1", invalid, 0.1)
        self.assertEqual(api["compare"](b"1", b"1.0", None), (False, None))


if __name__ == "__main__":
    unittest.main()
