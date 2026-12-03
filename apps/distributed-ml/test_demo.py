"""Check feature artifacts, ensemble votes, and the sample-weighted SGD math."""

import argparse
import json
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import numpy as np
import torch
from ml_worker import features, infer, probabilities, shard_data, weights_for
from pipeline import assemble
from sync_train import distributed_step, lower, rank_slice, train, upper


class LoopbackReduction:
    def __init__(self, values=()):
        self.values = list(values)
        self.records = []

    def __call__(self, bucket):
        self.records.append((0, 0, bucket.numel() * 4))
        return bucket + self.values.pop(0)


class DemoTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        torch.set_num_threads(1)

    def test_feature_order_and_edges(self):
        raw = np.arange(64, dtype=np.int16).reshape(1, 64) % 16
        intensity, horizontal, vertical = features(raw).reshape(3, 8, 8)
        np.testing.assert_array_equal(intensity, raw.reshape(8, 8) / 16)
        np.testing.assert_array_equal(horizontal[:, -1], 0)
        np.testing.assert_array_equal(vertical[-1, :], 0)
        self.assertEqual(vertical[0, 0], 0.5)
        self.assertEqual(horizontal[0, 0], 0.0625)
        with self.assertRaises(ValueError):
            features(raw * 10)

    def test_inference_soft_vote_and_duplicate_shard_rejection(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            x = features(np.ones((3, 64), dtype=np.int16))
            source, result, models = (
                root / "input.npz",
                root / "result.npz",
                root / "models",
            )
            models.mkdir()
            np.savez(source, ids=np.arange(3), x=x, labels=np.array([2, 3, 4]))
            expected = []
            for seed in (2, 3):
                weights = weights_for(192, 12, seed)
                expected.append(probabilities(x, weights))
                np.savez(
                    models / f"{seed}.npz",
                    **dict(zip(("w1", "b1", "w2", "b2"), weights)),
                )
            votes = infer(source, models, result)
            self.assertIsNone(votes)
            (actual,) = shard_data(result, ("probabilities",))
            np.testing.assert_allclose(actual, np.mean(expected, axis=0), rtol=1e-7)
            with self.assertRaisesRegex(ValueError, "duplicate"):
                assemble([result, result], ("ids", "probabilities"))

    def test_unequal_sample_counts_accumulate_before_one_optimizer_step(self):
        torch.manual_seed(31)
        x = torch.randn(7, 5)
        y = torch.arange(7)
        params = [torch.from_numpy(p).requires_grad_() for p in weights_for(5, 8, 7)]
        with torch.no_grad():
            other_upper, saved = upper(torch, x[2:], y[2:], params, 2)
            other_lower = lower(torch, saved, params)
            for overlap in (False, True):
                reducer = LoopbackReduction([other_upper, other_lower])
                with ThreadPoolExecutor(max_workers=1) as executor:
                    gradients, loss, _, _ = distributed_step(
                        torch,
                        x[:2],
                        y[:2],
                        params,
                        1,
                        reducer,
                        executor if overlap else None,
                        7,
                    )
                self.compare_autograd(params, x, y, gradients, loss)
            with self.assertRaisesRegex(ValueError, "sample count"):
                distributed_step(
                    torch,
                    x[:2],
                    y[:2],
                    params,
                    1,
                    LoopbackReduction([other_upper, other_lower]),
                    None,
                    8,
                )

    def test_partial_batch_can_leave_a_rank_empty(self):
        self.assertEqual(rank_slice(1, [3, 1], 0), slice(0, 0))
        self.assertEqual(rank_slice(1, [3, 1], 1), slice(0, 1))
        params = [torch.from_numpy(p) for p in weights_for(5, 8, 7)]
        empty, saved = upper(
            torch, torch.empty(0, 5), torch.empty(0, dtype=torch.long), params, 4
        )
        self.assertEqual(torch.count_nonzero(empty), 0)
        self.assertEqual(torch.count_nonzero(lower(torch, saved, params)), 0)

    def test_one_host_reference_is_reproducible(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            data = root / "tiny.npz"
            x = np.eye(10, dtype=np.float32)
            y = np.arange(10)
            np.savez(
                data,
                **{
                    key: value
                    for split in ("train", "valid", "test")
                    for key, value in ((f"{split}_x", x), (f"{split}_y", y))
                },
            )
            parser = argparse.ArgumentParser()
            from sync_train import arguments

            arguments(parser)
            records = []
            for i in range(2):
                args = parser.parse_args(
                    [
                        str(data),
                        "--output",
                        str(root / str(i)),
                        "--batch",
                        "7",
                        "--epochs",
                        "3",
                    ]
                )
                train(args)
                records.append(json.loads((args.output / "summary.json").read_bytes()))
            self.assertEqual(records[0]["weights_sha256"], records[1]["weights_sha256"])
            self.assertEqual(records[0]["samples_rank"], 30)

    @torch.enable_grad()
    def compare_autograd(self, params, x, y, gradients, loss):
        w1, b1, w2, b2 = params
        logits = (x @ w1 + b1).relu() @ w2 + b2
        reference = torch.nn.functional.cross_entropy(logits, y)
        self.assertAlmostEqual(loss, float(reference.detach()), places=6)
        for actual, expected in zip(gradients, torch.autograd.grad(reference, params)):
            torch.testing.assert_close(actual, expected, atol=3e-7, rtol=3e-6)


if __name__ == "__main__":
    unittest.main()
