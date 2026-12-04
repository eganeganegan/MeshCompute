#!/usr/bin/env python3
"""Prepare the pinned GROMACS Copernicus alanine dipeptide benchmark."""

import argparse
import shutil
from pathlib import Path
from urllib.request import urlopen

from ensemble import prepare
from md_worker import atomic, json_bytes, sha

REVISION = "e5418d32f951a0ae7ef5cd96e47f0bbbfef84000"
SOURCE = f"https://raw.githubusercontent.com/gromacs/copernicus/{REVISION}/examples/msm/alanine-dipeptide-msm"
MDP = """integrator = md
dt = 0.002
nstlist = 20
compressed-x-precision = 1000
nstenergy = 50
nstlog = 500
cutoff-scheme = Verlet
rlist = 0.9
coulombtype = PME
rcoulomb = 0.9
rvdw = 0.9
pbc = xyz
tcoupl = v-rescale
tc-grps = System
tau-t = 1
constraints = h-bonds
"""
COUPLING = """couple-moltype = Protein
couple-lambda0 = vdw-q
couple-lambda1 = none
couple-intramol = no
sc-alpha = 0.5
sc-power = 1
sc-sigma = 0.3
"""


def generate(root, forcefield):
    root.mkdir(parents=True, exist_ok=False)
    inputs = root / "source"
    inputs.mkdir()
    sources = {
        "upstream": SOURCE,
        "force_field": "AMBER99SB-ILDN",
        "water": "TIP3P",
        "structures": {},
    }
    for original, target in (("equil0.gro", "start.gro"), ("topol.top", "topol.top")):
        with urlopen(f"{SOURCE}/{original}", timeout=20) as stream:
            atomic(inputs / target, stream.read())
        sources["structures"][original] = sha(inputs / target)
    shutil.copytree(forcefield, inputs / "amber99sb-ildn.ff")
    atomic(inputs / "source.json", json_bytes(sources))
    atomic(inputs / "base.mdp", MDP.encode())
    prepare(inputs, root / "system")
    atomic(inputs / "base.mdp", (MDP + COUPLING).encode())
    prepare(inputs, root / "alchemical")
    features = [[5, 7, 9, 15], [7, 9, 15, 17]]
    common = {
        "features": features,
        "seed": 80320,
        "bins": 12,
        "steps": 5000,
        "stride": 50,
        "chunk_steps": 2500,
        "replicas": 4,
        "next_replicas": 4,
        "epochs": 3,
        "burn_in_steps": 500,
    }
    plans = {
        "fixed": common,
        "adaptive": {**common, "strategy": "adaptive"},
        "sweep": {
            **common,
            "steps": 500,
            "chunk_steps": 250,
            "burn_in_steps": 0,
            "replicas": 2,
            "epochs": 1,
            "temperatures_K": [295, 310],
        },
        "windows": {
            **common,
            "steps": 500,
            "chunk_steps": 250,
            "burn_in_steps": 0,
            "replicas": 1,
            "epochs": 1,
            "lambda_values": [0.0, 0.5, 1.0],
        },
        "reference": {
            **common,
            "steps": 500,
            "chunk_steps": 250,
            "burn_in_steps": 0,
            "replicas": 1,
            "epochs": 1,
        },
        "recovery": {
            **common,
            "steps": 30000,
            "chunk_steps": 7500,
            "burn_in_steps": 0,
            "replicas": 1,
            "epochs": 1,
        },
    }
    for name, options in plans.items():
        atomic(root / f"{name}.json", json_bytes(options))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument(
        "--forcefield",
        type=Path,
        required=True,
        help="GROMACS amber99sb-ildn.ff folder",
    )
    args = parser.parse_args()
    generate(args.directory, args.forcefield)


if __name__ == "__main__":
    main()
