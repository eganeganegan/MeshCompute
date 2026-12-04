"""Exploratory periodic-state allocation and root-block uncertainty."""

import hashlib
import math
import random
from collections import Counter, defaultdict
from itertools import pairwise

from md_worker import cluster_key, json_bytes


def seed_for(master, identifier):
    key = json_bytes(["mesh-md-seed-v1", master, identifier])
    return 1 + int.from_bytes(hashlib.sha256(key).digest()[:8], "big") % (2**31 - 1)


def observations(records, bins):
    counts = Counter()
    roots = defaultdict(Counter)
    representatives = {}
    for record in records:
        for step_angles in record["frames"]:
            key = cluster_key(step_angles[1:], bins)
            counts[key] += 1
            roots[record["root"]][key] += 1
        for key, candidate in record["candidates"].items():
            pair = (candidate["distance"], record["id"], candidate["step"])
            if key not in representatives or pair < representatives[key][0]:
                representatives[key] = pair, record, candidate
    return counts, dict(roots), representatives


def allocate(records, bins, count):
    """Prefer poorly sampled occupied bins and spread allocations within the epoch."""
    totals, roots, candidates = observations(records, bins)
    if not candidates:
        raise ValueError("adaptive selection requires analyzed configurations")
    allocated = Counter()
    result = []
    for _ in range(count):
        key = min(
            candidates,
            key=lambda key: (
                allocated[key],
                sum(hist[key] > 0 for hist in roots.values()),
                totals[key],
                key,
            ),
        )
        _, parent, frame = candidates[key]
        result.append((key, parent, frame))
        allocated[key] += 1
    return result


def js_bits(a, b):
    at, bt = sum(a.values()), sum(b.values())
    if not at or not bt:
        return None
    divergence = 0.0
    for key in a.keys() | b.keys():
        p, q = a.get(key, 0) / at, b.get(key, 0) / bt
        m = (p + q) / 2
        if p:
            divergence += p * math.log2(p / m) / 2
        if q:
            divergence += q * math.log2(q / m) / 2
    return max(0.0, divergence)


def root_intervals(roots, seed, samples=400):
    """Resample independent ancestral roots. Return exploratory visitation intervals."""
    if len(roots) < 2:
        return None
    rng = random.Random(seed)
    keys = sorted({key for counts in roots.values() for key in counts})
    source = list(roots.values())
    draws = {key: [] for key in keys}
    for _ in range(samples):
        distribution = Counter()
        for _ in source:
            distribution.update(rng.choice(source))
        total = distribution.total()
        for key in keys:
            draws[key].append(distribution[key] / total)
    index = int(samples * 0.025), int(samples * 0.975) - 1
    return {
        key: [values[i] for i in index]
        for key, raw in draws.items()
        if (values := sorted(raw))
    }


def diagnostics(records, bins, threshold, seed):
    current, root_counts, _ = observations(records, bins)
    history = []
    combined = Counter()
    previous = None
    for epoch in sorted({r["epoch"] for r in records}):
        wave = [r for r in records if r["epoch"] == epoch]
        occupancy, _, _ = observations(wave, bins)
        combined.update(occupancy)
        history.append(
            {
                "epoch": epoch,
                "occupied_bins": len(combined),
                "epoch_js_bits": None
                if previous is None
                else js_bits(previous, occupancy),
                "observed_seconds": max(r["accepted_seconds"] for r in wave),
            }
        )
        previous = occupancy
    reached = None
    for earlier, later in pairwise(history):
        if (
            earlier["epoch_js_bits"] is not None
            and later["epoch_js_bits"] is not None
            and later["occupied_bins"] >= 2
            and len(root_counts) >= 2
            and max(earlier["epoch_js_bits"], later["epoch_js_bits"]) <= threshold
        ):
            reached = later["observed_seconds"]
            break
    duration = sum(
        r["simulation"]["spec"]["steps"] * r["simulation"]["dt_ps"] / 1000
        for r in records
    )
    return {
        "occupied_bins": len(current),
        "frames": current.total(),
        "simulated_ns": duration,
        "occupied_bins_per_simulated_ns": len(current) / duration,
        "independent_roots": len(root_counts),
        "exploratory_visitation_95_percent": root_intervals(root_counts, seed),
        "epoch_history": history,
        "convergence_diagnostic_seconds": reached,
        "js_threshold_bits": threshold,
    }
