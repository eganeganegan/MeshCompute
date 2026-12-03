#!/usr/bin/env python3
"""Independent preprocessing, training, and inference jobs for the optical digits demo."""

import argparse
import hashlib
import json
import math
import os
import platform
import time
from pathlib import Path

import numpy as np


def require(test, message):
    if not test:
        raise ValueError(message)


def sha(path):
    with path.open("rb") as file:
        return "sha256:" + hashlib.file_digest(file, "sha256").hexdigest()


def write_json(path, value):
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(value, allow_nan=False, sort_keys=True) + "\n")
    temporary.replace(path)


def features(pixels):
    """Map 8×8 integer pixels to intensity and forward-difference features."""
    require(
        pixels.ndim == 2
        and pixels.shape[1] == 64
        and np.all((pixels >= 0) & (pixels <= 16)),
        "expected 64 integer pixels in [0,16]",
    )
    image = pixels.astype(np.float32).reshape(-1, 8, 8) / np.float32(16)
    horizontal = np.diff(image, axis=2, append=image[:, :, -1:])
    vertical = np.diff(image, axis=1, append=image[:, -1:, :])
    return np.concatenate(
        [block.reshape(-1, 64) for block in (image, horizontal, vertical)], axis=1
    )


def shard_data(path, names):
    with np.load(path, allow_pickle=False) as batch:
        return tuple(batch[name] for name in names)


def preprocess(path, output):
    ids, pixels, labels = shard_data(path, ("ids", "pixels", "labels"))
    require(
        len(ids) == len(pixels) == len(labels) and len(np.unique(ids)) == len(ids),
        "invalid shard IDs",
    )
    require(
        np.issubdtype(pixels.dtype, np.integer)
        and np.issubdtype(labels.dtype, np.integer)
        and labels.shape == ids.shape
        and np.all((labels >= 0) & (labels < 10)),
        "invalid digit records",
    )
    np.savez(output, ids=ids, x=features(pixels), labels=labels)


def weights_for(dimension, width, seed):
    random = np.random.default_rng(seed)

    def matrix(left, right):
        return random.standard_normal((left, right)).astype(np.float32) * np.float32(
            math.sqrt(2 / left)
        )

    return [
        matrix(dimension, width),
        np.zeros(width, dtype=np.float32),
        matrix(width, 10),
        np.zeros(10, dtype=np.float32),
    ]


def batches(count, size, epochs, seed):
    rng = np.random.default_rng(seed)
    for _ in range(epochs):
        order = rng.permutation(count)
        for start in range(0, count, size):
            yield order[start : start + size]


def probabilities(features, weights):
    a, b, c, d = weights
    # NumPy can report spurious BLAS errors on Apple silicon (gh-28687).
    if platform.system() == "Darwin" and platform.machine() == "arm64":
        activation = np.maximum(np.einsum("ij,jk->ik", features, a) + b, 0)
        logits = np.einsum("ij,jk->ik", activation, c) + d
    else:
        logits = np.maximum(features @ a + b, 0) @ c + d
    require(np.isfinite(logits).all(), "nonfinite model logits")
    odds = np.exp(logits - logits.max(axis=1, keepdims=True))
    return odds / odds.sum(axis=1, keepdims=True)


def scores(predictions, labels):
    require(
        predictions.shape == (len(labels), 10) and len(labels),
        "invalid evaluation shape",
    )
    require(
        np.isfinite(predictions).all()
        and np.all(predictions >= 0)
        and np.allclose(predictions.sum(axis=1), 1, atol=1e-5),
        "invalid probabilities",
    )
    return {
        "accuracy": float(np.mean(predictions.argmax(axis=1) == labels)),
        "cross_entropy": float(
            -np.log(
                np.maximum(predictions[np.arange(len(labels)), labels], 1e-30)
            ).mean()
        ),
        "examples": len(labels),
    }


def torch_device(backend, threads):
    import torch

    torch.set_num_threads(threads)
    if backend == "torch-mps":
        require(torch.backends.mps.is_available(), "MPS is unavailable")
        return torch, "mps"
    require(backend == "torch-cpu", "invalid PyTorch backend")
    return torch, "cpu"


def fit_torch(x, y, weights, trial, threads):
    torch, device = torch_device(trial["backend"], threads)
    xs = torch.from_numpy(x).to(device)
    ys = torch.from_numpy(y.astype(np.int64)).to(device)
    params = [torch.tensor(p, device=device, requires_grad=True) for p in weights]
    for ids in batches(len(y), trial["batch"], trial["epochs"], trial["seed"]):
        ids = torch.from_numpy(ids).to(device)
        a, b, c, d = params
        logits = (xs[ids] @ a + b).relu() @ c + d
        loss = torch.nn.functional.cross_entropy(logits, ys[ids])
        gradients = torch.autograd.grad(loss, params)
        with torch.no_grad():
            for parameter, gradient in zip(params, gradients):
                parameter.add_(gradient, alpha=-trial["rate"])
    return [p.detach().cpu().numpy() for p in params], torch.__version__


def fit_mlx(x, y, weights, trial):
    import mlx.core as mx

    require(
        platform.system() == "Darwin" and mx.metal.is_available(),
        "MLX Metal is unavailable",
    )
    mx.set_default_device(mx.gpu)
    xs, ys = mx.array(x), mx.array(y.astype(np.int32))
    params = tuple(mx.array(p) for p in weights)

    def loss(params, inputs, labels):
        a, b, c, d = params
        logits = mx.maximum(inputs @ a + b, 0) @ c + d
        likelihood = mx.take_along_axis(logits, labels[:, None], axis=1).squeeze(axis=1)
        return (mx.logsumexp(logits, axis=1) - likelihood).mean()

    gradient = mx.grad(loss)
    for ids in batches(len(y), trial["batch"], trial["epochs"], trial["seed"]):
        index = mx.array(ids.astype(np.int32))
        grads = gradient(params, xs[index], ys[index])
        params = tuple(p - trial["rate"] * g for p, g in zip(params, grads))
        mx.eval(*params)
    from importlib.metadata import version

    return [np.array(p) for p in params], version("mlx")


def validated_trial(trial):
    for key, low, high in (
        ("width", 1, 1024),
        ("epochs", 1, 300),
        ("batch", 1, 4096),
        ("seed", 0, 2**32 - 1),
    ):
        require(type(trial[key]) is int and low <= trial[key] <= high, f"invalid {key}")
    require(
        type(trial["rate"]) in (int, float) and 0 < trial["rate"] <= 2,
        "invalid learning rate",
    )
    require(
        trial["backend"] in ("torch-cpu", "torch-mps", "mlx"),
        "unknown training backend",
    )


def train(data, trial, output, metadata, threads):
    validated_trial(trial)
    x, y, valid_x, valid_y = shard_data(
        data, ("train_x", "train_y", "valid_x", "valid_y")
    )
    model = weights_for(x.shape[1], trial["width"], trial["seed"])
    started = time.monotonic()
    if trial["backend"] == "mlx":
        model, version = fit_mlx(x, y, model, trial)
    else:
        model, version = fit_torch(x, y, model, trial, threads)
    elapsed = time.monotonic() - started
    np.savez(output, **dict(zip(("w1", "b1", "w2", "b2"), model)))
    record = {
        "trial": trial,
        "backend_version": version,
        "host": platform.node(),
        "platform": [platform.system(), platform.machine()],
        "seconds": elapsed,
        "threads": threads,
        "dataset_sha256": sha(data),
        "model_sha256": sha(output),
        "validation": scores(probabilities(valid_x, model), valid_y),
    }
    write_json(metadata, record)
    return record


def infer(data, models, output):
    ids, x, labels = shard_data(data, ("ids", "x", "labels"))
    prediction = None
    count = 0
    singles = []
    for model in sorted(models.glob("*.npz")):
        weights = shard_data(model, ("w1", "b1", "w2", "b2"))
        votes = probabilities(x, weights)
        singles.append(votes)
        prediction = (
            votes.astype(np.float64) if prediction is None else prediction + votes
        )
        count += 1
    require(count > 0, "inference needs model artifacts")
    np.savez(
        output,
        ids=ids,
        labels=labels,
        probabilities=prediction / count,
        members=np.stack(singles),
    )


def probe(backend):
    if backend == "mlx":
        from importlib.metadata import version

        import mlx.core as mx

        require(
            platform.system() == "Darwin" and mx.metal.is_available(),
            "MLX Metal is unavailable",
        )
        mx.set_default_device(mx.gpu)
        mx.eval(mx.array([1.0]) + 1)
        return version("mlx")
    torch, device = torch_device(backend, 1)
    (torch.ones(2, device=device) + 1).cpu()
    return torch.__version__


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("preprocess")
    commands.add_parser("train")
    commands.add_parser("infer")
    capability = commands.add_parser("probe")
    capability.add_argument("backend")
    arguments = parser.parse_args()
    try:
        if arguments.command == "probe":
            print(
                json.dumps(
                    {"backend": arguments.backend, "version": probe(arguments.backend)}
                )
            )
        elif arguments.command == "preprocess":
            preprocess(Path("input.npz"), Path("features.npz"))
        elif arguments.command == "train":
            train(
                Path("training.npz"),
                json.loads(Path("trial.json").read_text()),
                Path("weights.npz"),
                Path("metrics.json"),
                int(os.environ.get("MESH_CPU_SLOTS", "1")),
            )
        else:
            infer(Path("features.npz"), Path("models"), Path("predictions.npz"))
    except (OSError, ValueError, RuntimeError, ImportError) as error:
        parser.exit(1, f"mesh-ml-worker: {error}\n")


if __name__ == "__main__":
    main()
