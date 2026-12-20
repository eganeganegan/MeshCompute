import concurrent.futures
import hashlib
import io
import json
import os
import subprocess
import tarfile
import tempfile
import time
import unittest
from pathlib import Path

import install


class Lab(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.d = Path(tmp.name)

    def test_install(self):
        d = self.d
        subprocess.run(
            ["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", "key"],
            cwd=d,
            check=True,
        )
        (d / "trusted").write_text("mesh-release " + (d / "key.pub").read_text())
        archive = d / ("mesh-123456789abc-" + install.target() + ".tar.gz")
        with tarfile.open(archive, "w:gz") as tar:
            for name in ("mesh", "mesh-worker", "build.json"):
                data = json.dumps({"target": install.target()}).encode()
                item = tarfile.TarInfo(name)
                item.size = len(data)
                tar.addfile(item, io.BytesIO(data))
        (d / "SHA256SUMS").write_text(
            hashlib.sha256(archive.read_bytes()).hexdigest()
            + "  "
            + archive.name
            + "\n"
        )
        subprocess.run(
            [
                "ssh-keygen",
                "-Y",
                "sign",
                "-n",
                "meshcompute-releases",
                "-f",
                "key",
                "SHA256SUMS",
            ],
            cwd=d,
            check=True,
        )
        install.install(d, d / "trusted", d / "bin")
        self.assertTrue(os.access(d / "bin/mesh", os.X_OK))
        archive.write_bytes(b"bad")
        with self.assertRaises(ValueError):
            install.install(d, d / "trusted", d / "bin")

    def test_pair(self):
        root = Path(__file__).resolve().parents[1]
        mesh = root / "target/debug/mesh"
        demo = root / "examples/personal"

        def env(home):
            return {
                "PATH": str(demo) + ":" + os.environ["PATH"],
                "HOME": str(self.d),
                "MESH_HOME": str(self.d / home),
            }

        def run(home, *args, check=True):
            return subprocess.run(
                [mesh, *args],
                cwd=self.d,
                env=env(home),
                check=check,
                capture_output=True,
                timeout=30,
            )

        def start(home, *args):
            child = subprocess.Popen(
                [mesh, *args], cwd=self.d, env=env(home), stdout=subprocess.PIPE
            )

            def stop():
                child.terminate()
                child.wait(timeout=12)
                child.stdout.close()

            self.addCleanup(stop)
            return child

        allow = ["--allow", demo / "mesh-demo"]
        server = start("controller", "init", *allow)
        self.assertTrue(server.stdout.readline())
        self.assertTrue(server.stdout.readline().startswith(b"https:"))
        run("controller", "invite", "ticket")
        ticket = json.loads((self.d / "ticket").read_text())
        (self.d / "old").write_text(json.dumps(dict(ticket, expires=1)))
        self.assertNotEqual(run("w", "join", "old", "req", check=False).returncode, 0)
        for name in ("req", "retry"):
            run("w", "join", "ticket", name, *allow)
        self.assertEqual((self.d / "req").read_bytes(), (self.d / "retry").read_bytes())

        def redeem(i):
            return run(
                "controller", "invite", "--redeem", "req", "reply" + str(i), check=False
            ).returncode

        with concurrent.futures.ThreadPoolExecutor(2) as executor:
            codes = list(executor.map(redeem, range(2)))
        self.assertEqual(sorted(codes), [0, 1])
        self.assertNotEqual(redeem(2), 0)
        reply = "reply" + str(codes.index(0))
        data = json.loads((self.d / reply).read_text())
        data["ca.pem"] = "other"
        (self.d / "wrong").write_text(json.dumps(data))
        self.assertNotEqual(run("w", "join", "wrong", check=False).returncode, 0)
        start("w", "join", reply)
        for _ in range(70):
            nodes = json.loads(run("controller", "nodes").stdout)
            if sum(n["online"] for n in nodes) == 2:
                break
            time.sleep(0.2)
        else:
            self.fail("registration")
        args = [
            "--json",
            "--array",
            demo / "inputs/1.dat",
            demo / "inputs/2.dat",
            "--",
            "mesh-demo",
            "{input}",
        ]
        report = json.loads(run("controller", "verify", *args).stdout)
        self.assertEqual(len(report["checks"]), 2)
        result = json.loads(
            run("controller", "optimize", "--verified-only", *args).stdout
        )
        self.assertEqual(len(result["counts"]), 2)
        self.assertEqual(
            [Path(x["output"]).read_text() for x in result["items"]], ["1\n", "4\n"]
        )
        server.terminate()
        server.wait(timeout=12)
        again = start("controller", "init", "--interactive")
        self.assertTrue(again.stdout.readline().startswith(b"https:"))
        self.assertEqual(len(json.loads(run("controller", "jobs").stdout)), 6)


if __name__ == "__main__":
    unittest.main()
