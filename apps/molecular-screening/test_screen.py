"""Unit tests for the operator and worker contracts without a scientific executable."""

import argparse
import sqlite3
import unittest

from screen import batch_size, initialize, reserve
from screen_worker import configuration, digest_bytes, ligand_seed, pose_scores

OPTIONS = {
    "center": [15.190, 53.903, 16.917],
    "size": [20.0, 20.0, 20.0],
}
RECEPTOR = digest_bytes(b"receptor")
POSE = "MODEL 1\nREMARK VINA RESULT: -8.5 0.0 0.0\nATOM  fragment\nENDMDL\n"


class ScreeningTests(unittest.TestCase):
    def test_seed_is_stable_and_scoped_to_inputs(self):
        options = configuration(OPTIONS)
        first = ligand_seed(options, RECEPTOR, "a", digest_bytes(b"a"))
        self.assertTrue(1 <= first < 2**31)
        self.assertEqual(first, ligand_seed(options, RECEPTOR, "a", digest_bytes(b"a")))
        self.assertNotEqual(
            first, ligand_seed(options, RECEPTOR, "a", digest_bytes(b"changed"))
        )
        self.assertNotEqual(
            first, ligand_seed(options, digest_bytes(b"other"), "a", digest_bytes(b"a"))
        )

    def test_config_and_pose_validation(self):
        for params in (
            {"size": [0, 20, 20]},
            {"center": [float("nan"), 0, 0]},
            {"num_modes": True},
        ):
            with self.subTest(params=params), self.assertRaises(ValueError):
                configuration({**OPTIONS, **params})
        self.assertEqual(pose_scores(POSE)[0]["affinity_kcal_mol"], -8.5)
        for malformed in (
            POSE.replace("ENDMDL", ""),
            POSE.replace("-8.5", "NaN"),
            POSE.replace("MODEL 1", "MODEL 2"),
        ):
            with self.subTest(malformed=malformed), self.assertRaises(ValueError):
                pose_scores(malformed)

    def test_batch_sizing_and_durable_reservation(self):
        args = argparse.Namespace(
            policy="adaptive",
            initial_batch=2,
            max_batch=6,
            target_seconds=12.0,
            cpus=1,
            max_inflight=8,
            controller="http://localhost:50051",
            runner="/opt/mesh-screen-worker",
            pool="pool",
            workers=[],
            memory_mib=256,
            attempts=2,
            queue_timeout=30,
        )
        self.assertEqual(batch_size(args, None, 16, 3), 2)
        self.assertEqual(batch_size(args, 0.5, 16, 3), 6)
        self.assertEqual(batch_size(args, 0.5, 3, 3), 1)
        self.assertEqual(batch_size(args, 20, 30, 3), 1)
        options = configuration(OPTIONS)
        manifest = {
            "receptor": {"sha256": RECEPTOR},
            "options": options,
            "ligands": [
                {"id": name, "class": None, "sha256": digest_bytes(name.encode())}
                for name in "abcdef"
            ],
        }
        workers = {
            "mac": {"id": "mac-id", "slots": 1},
            "linux": {"id": "linux-id", "slots": 1},
        }
        with sqlite3.connect(":memory:") as db:
            db.row_factory = sqlite3.Row
            initialize(db, args, manifest, RECEPTOR, RECEPTOR)
            self.assertTrue(reserve(db, args, options, RECEPTOR, RECEPTOR, workers))
            self.assertTrue(reserve(db, args, options, RECEPTOR, RECEPTOR, workers))
            self.assertFalse(reserve(db, args, options, RECEPTOR, RECEPTOR, workers))
            self.assertEqual(
                list(
                    map(
                        tuple,
                        db.execute("SELECT state,count(*) FROM ligands GROUP BY state"),
                    )
                ),
                [("active", 4), ("pending", 2)],
            )
            batches = [
                dict(row) for row in db.execute("SELECT * FROM batches ORDER BY id")
            ]
            self.assertEqual(
                [row["label"] for row in batches], ["pool,linux", "pool,mac"]
            )
            initialize(db, args, manifest, RECEPTOR, RECEPTOR)
            self.assertEqual(
                batches,
                [dict(row) for row in db.execute("SELECT * FROM batches ORDER BY id")],
            )
            args.cpus = 2
            with self.assertRaisesRegex(ValueError, "contract changed"):
                initialize(db, args, manifest, RECEPTOR, RECEPTOR)


if __name__ == "__main__":
    unittest.main()
