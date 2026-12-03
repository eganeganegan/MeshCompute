"""Test ensemble contracts and periodic sampling without GROMACS."""

import io
import math
import tarfile
import tempfile
import unittest
from pathlib import Path

from ensemble import plan
from md_worker import cluster_key, dihedral, pack, unpack
from sampling import allocate, diagnostics, js_bits, root_intervals, seed_for


class DynamicsTests(unittest.TestCase):
    def test_plan_rejects_unaligned_trajectory_and_adaptive_alchemy(self):
        features = [[1, 2, 3, 4], [2, 3, 4, 5]]
        self.assertEqual(plan({"features": features})["steps"], 5000)
        for invalid in (
            {"chunk_steps": 11},
            {"lambda_values": [0, 0, 1]},
            {"strategy": "adaptive", "lambda_values": [0, 1]},
        ):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                plan({"features": features, **invalid})

    def test_checkpoint_manifest_and_safe_members(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            data = root / "data"
            data.mkdir()
            (data / "state.cpt").write_bytes(b"fixture")
            artifact = root / "data.tar"
            pack(artifact, data, {"completed_steps": 125})
            output = root / "output"
            output.mkdir()
            self.assertEqual(unpack(artifact, output)["completed_steps"], 125)
            self.assertEqual((output / "state.cpt").read_bytes(), b"fixture")
            with tarfile.open(artifact, "w") as archive:
                member = tarfile.TarInfo("../escape")
                member.size = 1
                archive.addfile(member, io.BytesIO(b"x"))
            with self.assertRaisesRegex(ValueError, "invalid bundle member"):
                unpack(artifact, output)
            self.assertFalse((root / "escape").exists())

    def test_periodic_dihedral_and_consistent_bin(self):
        points = [(0.1, 0.2, 0.3), (0.2, 0.1, 0.3), (0.3, 0.2, 0.3), (0.4, 0.2, 0.4)]
        angle = dihedral(points, [1, 1, 1])
        shifted = [(p[0] + 1 if i % 2 else p[0], *p[1:]) for i, p in enumerate(points)]
        self.assertAlmostEqual(angle, dihedral(shifted, [1, 1, 1]))
        self.assertEqual(cluster_key([-180], 12), cluster_key([180], 12))
        self.assertTrue(math.isfinite(angle))

    def test_allocation_and_root_uncertainty(self):
        first = cluster_key([-75], 12)
        second = cluster_key([75], 12)

        def row(name, root, epoch, angle, repeats):
            return {
                "id": name,
                "root": root,
                "epoch": epoch,
                "accepted_seconds": 2 * epoch,
                "simulation": {"spec": {"steps": 100}, "dt_ps": 0.002},
                "frames": [[i, angle] for i in range(repeats)],
                "candidates": {cluster_key([angle], 12): {"distance": 1, "step": 0}},
            }

        records = [
            row("a", "a", 0, -75, 5),
            row("b", "b", 0, 75, 1),
            row("c", "a", 1, -75, 1),
        ]
        self.assertEqual(
            [choice[0] for choice in allocate(records, 12, 2)], [second, first]
        )
        self.assertEqual(diagnostics(records, 12, 0.1, 42)["independent_roots"], 2)
        self.assertIsNone(root_intervals({"a": {first: 1}}, 1))
        self.assertAlmostEqual(js_bits({first: 2}, {second: 5}), 1)
        self.assertEqual(seed_for(10, "row"), seed_for(10, "row"))
        self.assertNotEqual(seed_for(10, "row"), seed_for(10, "another-row"))


if __name__ == "__main__":
    unittest.main()
