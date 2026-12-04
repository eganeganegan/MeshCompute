#!/usr/bin/env python3
"""Compare Mesh sample-weighted synchronous SGD with full-batch PyTorch autograd."""

import argparse
import hashlib
import json
import os
import platform
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path

import numpy as np
from ml_worker import batches, require, sha, shard_data, weights_for, write_json


def rank_slice(size, shares, rank):
    total = sum(shares)
    left = size * sum(shares[:rank]) // total
    right = size * sum(shares[: rank + 1]) // total
    return slice(left, right)


def upper(torch, x, y, params, micro):
    w1, b1, w2, b2 = params
    grad_w2, grad_b2 = torch.zeros_like(w2), torch.zeros_like(b2)
    loss = torch.zeros(())
    saved = []
    for start in range(0, len(y), micro):
        inputs, labels = x[start : start + micro], y[start : start + micro]
        activation = (inputs @ w1 + b1).relu()
        logp = torch.nn.functional.log_softmax(activation @ w2 + b2, dim=1)
        rows = torch.arange(len(labels))
        loss -= logp[rows, labels].sum()
        delta = logp.exp()
        delta[rows, labels] -= 1
        grad_w2.add_(activation.T @ delta)
        grad_b2.add_(delta.sum(dim=0))
        saved.append((inputs, activation > 0, delta))
    count = torch.tensor([len(y)], dtype=torch.float32)
    return torch.cat((grad_w2.flatten(), grad_b2, count, loss.reshape(1))), saved


def lower(torch, saved, params):
    w1, b1, w2, _ = params
    grad_w1, grad_b1 = torch.zeros_like(w1), torch.zeros_like(b1)
    for x, mask, delta in saved:
        gradient = (delta @ w2.T) * mask
        grad_w1.add_(x.T @ gradient)
        grad_b1.add_(gradient.sum(dim=0))
    return torch.cat((grad_w1.flatten(), grad_b1))


def measure(torch, params, x, y):
    with torch.no_grad():
        w1, b1, w2, b2 = params
        logits = (x @ w1 + b1).relu() @ w2 + b2
        return {
            "accuracy": float((logits.argmax(dim=1) == y).float().mean()),
            "cross_entropy": float(torch.nn.functional.cross_entropy(logits, y)),
        }


class Reduce:
    def __init__(self, torch, mesh, group, algorithm):
        self.torch = torch
        self.mesh = mesh
        self.group = group
        self.spec = {
            "operation": "all-reduce",
            "reduction": "sum",
            "algorithm": algorithm,
        }
        self.records = []

    def __call__(self, bucket):
        start = time.perf_counter()
        data = [self.mesh.Tensor.floats(bucket.numpy(), precision="f32")]
        result = self.group.collective(self.spec, data)
        tensor = self.torch.from_numpy(result[0].numpy())
        end = time.perf_counter()
        self.records.append((start, end, bucket.numel() * 4))
        return tensor


def distributed_step(torch, x, y, params, micro, reduce, lane, expected):
    first, saved = upper(torch, x, y, params, micro)
    sending = lane.submit(reduce, first) if lane else None
    lower_start = time.perf_counter()
    second = lower(torch, saved, params)
    lower_end = time.perf_counter()
    wait_start = time.perf_counter()
    first = sending.result() if sending else reduce(first)
    second = reduce(second)
    wait = time.perf_counter() - wait_start
    count = float(first[-2])
    require(
        count == expected and count > 0,
        "reduced sample count differs from the global batch",
    )
    w1, b1, w2, b2 = params
    gradients = (
        second[: w1.numel()].view_as(w1) / count,
        second[w1.numel() :].view_as(b1) / count,
        first[: w2.numel()].view_as(w2) / count,
        first[w2.numel() : -2].view_as(b2) / count,
    )
    start, end, _ = reduce.records[-2]
    overlap = max(0, min(end, lower_end) - max(start, lower_start))
    return gradients, float(first[-1]) / count, wait, overlap


def check_group(mesh, group, contract):
    digest = hashlib.sha256(json.dumps(contract, sort_keys=True).encode()).digest()
    slot = np.zeros((group.size, len(digest)), dtype=np.float32)
    slot[group.rank] = np.frombuffer(digest, dtype=np.uint8)
    tensor = mesh.Tensor.floats(slot, precision="f32", shape=slot.shape)
    result = group.collective(
        {"operation": "all-reduce", "reduction": "sum", "algorithm": "ring"}, [tensor]
    )[0].numpy()
    require(
        np.all(result == slot[group.rank]),
        "ranks disagree on training data or configuration",
    )


def train(args, mesh=None, group=None):
    import torch

    torch.set_num_threads(args.threads)
    xs, ys, vs, vy, ts, ty = shard_data(
        args.data, ("train_x", "train_y", "valid_x", "valid_y", "test_x", "test_y")
    )
    x, vx, tx = (torch.from_numpy(a) for a in (xs, vs, ts))
    y, vy, ty = (torch.from_numpy(a.astype(np.int64)) for a in (ys, vy, ty))
    require(0 < args.batch <= 2**24 and 0 < args.micro, "invalid batch size")
    require(
        args.width > 0 and args.epochs > 0 and 0 < args.rate <= 2,
        "invalid training configuration",
    )
    distributed = group is not None
    require(distributed or not args.overlap, "overlap requires a Mesh group")
    params = [
        torch.from_numpy(p).requires_grad_(not distributed)
        for p in weights_for(x.shape[1], args.width, args.seed)
    ]
    rank = group.rank if distributed else 0
    shares = args.shares if distributed else [1]
    require(
        len(shares) == (group.size if distributed else 1)
        and all(n > 0 for n in shares),
        "provide one positive work share per group rank",
    )
    require(
        args.delay_ms >= 0
        and (args.delay_ms == 0 or 0 <= args.delay_rank < len(shares)),
        "invalid straggler settings",
    )
    data_digest = sha(args.data)
    config = {
        key: getattr(args, key)
        for key in (
            "seed",
            "width",
            "rate",
            "batch",
            "micro",
            "epochs",
            "algorithm",
            "overlap",
        )
    }
    reduce = Reduce(torch, mesh, group, args.algorithm) if distributed else None
    history = []
    seen, epoch_loss, waiting, overlapped = 0, 0.0, 0.0, 0.0
    with ExitStack() as stack:
        lane = (
            stack.enter_context(ThreadPoolExecutor(max_workers=1))
            if args.overlap
            else None
        )
        if distributed:
            check_group(
                mesh, group, {"data_sha256": data_digest, "shares": shares, **config}
            )
            group.barrier()
        started = time.perf_counter()
        for step, ids in enumerate(
            batches(len(y), args.batch, args.epochs, args.seed), 1
        ):
            local = torch.from_numpy(ids[rank_slice(len(ids), shares, rank)])
            inputs, labels = x[local], y[local]
            seen += len(local)
            if args.delay_ms and rank == args.delay_rank:
                time.sleep(args.delay_ms / 1000)
            if distributed:
                gradients, loss, wait, overlap = distributed_step(
                    torch, inputs, labels, params, args.micro, reduce, lane, len(ids)
                )
                waiting += wait
                overlapped += overlap
            else:
                w1, b1, w2, b2 = params
                logits = (inputs @ w1 + b1).relu() @ w2 + b2
                objective = torch.nn.functional.cross_entropy(logits, labels)
                gradients = torch.autograd.grad(objective, params)
                loss = float(objective.detach())
            with torch.no_grad():
                for parameter, gradient in zip(params, gradients):
                    parameter.add_(gradient, alpha=-args.rate)
            epoch_loss += loss * len(ids)
            if step % ((len(y) + args.batch - 1) // args.batch) == 0:
                history.append(
                    {
                        "epoch": len(history) + 1,
                        "seconds": time.perf_counter() - started,
                        "train_cross_entropy": epoch_loss / len(y),
                        **measure(torch, params, vx, vy),
                    }
                )
                epoch_loss = 0.0
        elapsed = time.perf_counter() - started
    args.output.mkdir(parents=True, exist_ok=True)
    model = args.output / "weights.npz"
    np.savez(
        model,
        **dict(zip(("w1", "b1", "w2", "b2"), (p.detach().numpy() for p in params))),
    )
    result = {
        "dataset_sha256": data_digest,
        "weights_sha256": sha(model),
        "torch": str(torch.__version__),
        "numpy": np.__version__,
        "host": [platform.node(), platform.system(), platform.machine()],
        "rank": rank,
        "shares": shares,
        "samples_rank": seen,
        "samples_global": len(y) * args.epochs,
        "config": {
            **config,
            "threads": args.threads,
            "delay_ms": args.delay_ms,
            "delay_rank": args.delay_rank,
        },
        "seconds": elapsed,
        "examples_per_second": len(y) * args.epochs / elapsed,
        "seconds_to_validation_90": next(
            (r["seconds"] for r in history if r["accuracy"] >= 0.90), None
        ),
        "epochs": history,
        "test": measure(torch, params, tx, ty),
        "logical_reduced_input_bytes_per_rank": sum(item[2] for item in reduce.records)
        if reduce
        else 0,
        "allreduce_call_seconds": sum(end - start for start, end, _ in reduce.records)
        if reduce
        else 0,
        "exposed_collective_wait_seconds": waiting,
        "upper_reduction_lower_compute_overlap_seconds": overlapped,
    }
    write_json(args.output / "summary.json", result)
    return result


def run(args):
    if args.manifest is None:
        return train(args)
    import meshcompute

    secret = (
        args.token_file.read_text().strip()
        if args.token_file
        else os.environ.get("MESH_ML_GROUP_TOKEN")
    )
    require(bool(secret), "provide a Mesh group token")
    tls = None
    if args.tls:
        tls = dict(
            zip(("ca", "certificate", "key"), (str(p.resolve()) for p in args.tls))
        )
    with meshcompute.group(
        str(args.manifest), args.rank, token=secret, tls=tls, timeout=60
    ) as group:
        record = train(args, meshcompute, group)
        group.finish()
    return record


def arguments(parser):
    parser.add_argument("data", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--manifest", type=Path)
    parser.add_argument("--rank", type=int, default=0)
    parser.add_argument("--token-file", type=Path)
    parser.add_argument("--tls", type=Path, nargs=3, metavar=("CA", "CERT", "KEY"))
    parser.add_argument("--shares", nargs="+", type=int, default=[1, 1])
    parser.add_argument(
        "--algorithm",
        choices=("recursive-doubling", "ring"),
        default="recursive-doubling",
    )
    parser.add_argument("--overlap", action="store_true")
    parser.add_argument("--batch", type=int, default=128)
    parser.add_argument("--micro", type=int, default=32)
    parser.add_argument("--epochs", type=int, default=12)
    parser.add_argument("--width", type=int, default=128)
    parser.add_argument("--rate", type=float, default=0.35)
    parser.add_argument("--seed", type=int, default=91)
    parser.add_argument("--threads", type=int, default=1)
    parser.add_argument("--delay-rank", type=int, default=1)
    parser.add_argument("--delay-ms", type=float, default=0)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    arguments(parser)
    print(json.dumps(run(parser.parse_args()), indent=2))


if __name__ == "__main__":
    main()
