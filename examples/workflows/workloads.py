#!/usr/bin/env python3
"""Dependency-free reference workloads for the MeshCompute workflow examples."""

import argparse
import csv
import hashlib
import json
import math
import pathlib
import random


def write_json(path, value):
    target = pathlib.Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n")


def json_files(root):
    return sorted(pathlib.Path(root).rglob("*.json"))


def dock(args):
    ligands = json.loads(pathlib.Path(args.ligands).read_text())
    coordinates = ligands[args.ligand]
    score = sum((value - 0.5) ** 2 for value in coordinates)
    write_json(args.output, {"ligand": args.ligand, "score": round(score, 8)})


def rank(args):
    scores = [json.loads(path.read_text()) for path in json_files(args.scores)]
    scores.sort(key=lambda item: (item["score"], item["ligand"]))
    write_json(args.output, {"ranking": scores})


def monte_carlo(args):
    generator = random.Random(args.seed)
    inside = 0
    for _ in range(args.samples):
        x, y = generator.random(), generator.random()
        inside += x * x + y * y <= 1.0
    write_json(
        args.output,
        {"seed": args.seed, "samples": args.samples, "pi": 4.0 * inside / args.samples},
    )


def summarize(args):
    values = [json.loads(path.read_text()) for path in json_files(args.results)]
    estimates = [value["pi"] for value in values]
    mean = sum(estimates) / len(estimates)
    write_json(
        args.output,
        {
            "runs": len(estimates),
            "mean": mean,
            "standard_deviation": math.sqrt(
                sum((value - mean) ** 2 for value in estimates) / len(estimates)
            ),
        },
    )


def read_pgm(path):
    tokens = pathlib.Path(path).read_text().split()
    if tokens[0] != "P2":
        raise ValueError("example supports ASCII PGM (P2) only")
    width, height, maximum = map(int, tokens[1:4])
    pixels = list(map(int, tokens[4:]))
    if len(pixels) != width * height:
        raise ValueError("invalid PGM pixel count")
    return width, height, maximum, pixels


def image(args):
    source = pathlib.Path(args.images) / args.name
    width, height, maximum, pixels = read_pgm(source)
    if args.operation == "invert":
        pixels = [maximum - value for value in pixels]
    else:
        pixels = [maximum if value >= maximum // 2 else 0 for value in pixels]
    target = pathlib.Path(args.output)
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(
        f"P2\n{width} {height}\n{maximum}\n" + " ".join(map(str, pixels)) + "\n"
    )


def manifest(args):
    records = []
    for path in sorted(pathlib.Path(args.images).rglob("*")):
        if path.is_file():
            records.append(
                {
                    "file": str(path.relative_to(args.images)),
                    "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
                }
            )
    write_json(args.output, {"images": records})


def integrate(args):
    left = args.segment / args.segments
    right = (args.segment + 1) / args.segments
    step = (right - left) / args.steps
    total = 0.0
    for index in range(args.steps + 1):
        x = left + index * step
        total += (0.5 if index in (0, args.steps) else 1.0) * x * x
    write_json(args.output, {"segment": args.segment, "integral": total * step})


def reduce_integral(args):
    partials = [json.loads(path.read_text())["integral"] for path in json_files(args.partials)]
    write_json(args.output, {"integral": sum(partials), "expected": 1.0 / 3.0})


def preprocess(args):
    source = pathlib.Path(args.datasets) / args.name
    rows = list(csv.DictReader(source.open()))
    selected = [row for row in rows if float(row["value"]) >= args.minimum]
    target = pathlib.Path(args.output)
    target.parent.mkdir(parents=True, exist_ok=True)
    with target.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=["source", "sample", "value"])
        writer.writeheader()
        for row in selected:
            writer.writerow(
                {"source": args.name, "sample": row["sample"], "value": float(row["value"])}
            )


def combine(args):
    rows = []
    for path in sorted(pathlib.Path(args.parts).rglob("*")):
        if path.is_file():
            with path.open() as handle:
                rows.extend(csv.DictReader(handle))
    rows.sort(key=lambda row: (row["source"], row["sample"]))
    target = pathlib.Path(args.output)
    target.parent.mkdir(parents=True, exist_ok=True)
    with target.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=["source", "sample", "value"])
        writer.writeheader()
        writer.writerows(rows)


def parser():
    root = argparse.ArgumentParser()
    commands = root.add_subparsers(required=True)

    command = commands.add_parser("dock")
    command.add_argument("--ligands", required=True)
    command.add_argument("--ligand", required=True)
    command.add_argument("--output", required=True)
    command.set_defaults(run=dock)

    command = commands.add_parser("rank")
    command.add_argument("--scores", required=True)
    command.add_argument("--output", required=True)
    command.set_defaults(run=rank)

    command = commands.add_parser("monte-carlo")
    command.add_argument("--seed", type=int, required=True)
    command.add_argument("--samples", type=int, required=True)
    command.add_argument("--output", required=True)
    command.set_defaults(run=monte_carlo)

    command = commands.add_parser("summarize")
    command.add_argument("--results", required=True)
    command.add_argument("--output", required=True)
    command.set_defaults(run=summarize)

    command = commands.add_parser("image")
    command.add_argument("--images", required=True)
    command.add_argument("--name", required=True)
    command.add_argument("--operation", choices=("invert", "threshold"), required=True)
    command.add_argument("--output", required=True)
    command.set_defaults(run=image)

    command = commands.add_parser("manifest")
    command.add_argument("--images", required=True)
    command.add_argument("--output", required=True)
    command.set_defaults(run=manifest)

    command = commands.add_parser("integrate")
    command.add_argument("--segment", type=int, required=True)
    command.add_argument("--segments", type=int, required=True)
    command.add_argument("--steps", type=int, required=True)
    command.add_argument("--output", required=True)
    command.set_defaults(run=integrate)

    command = commands.add_parser("reduce-integral")
    command.add_argument("--partials", required=True)
    command.add_argument("--output", required=True)
    command.set_defaults(run=reduce_integral)

    command = commands.add_parser("preprocess")
    command.add_argument("--datasets", required=True)
    command.add_argument("--name", required=True)
    command.add_argument("--minimum", type=float, required=True)
    command.add_argument("--output", required=True)
    command.set_defaults(run=preprocess)

    command = commands.add_parser("combine")
    command.add_argument("--parts", required=True)
    command.add_argument("--output", required=True)
    command.set_defaults(run=combine)
    return root


if __name__ == "__main__":
    arguments = parser().parse_args()
    arguments.run(arguments)
