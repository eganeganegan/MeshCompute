#!/usr/bin/env python3
"""Fetch public c-Abl controls, prepare a deterministic DUD-E subset, and check redocking."""

import argparse
import gzip
import json
import math
import re
from pathlib import Path
from urllib.request import urlopen

from screen_worker import atomic_bytes, digest, encoded

VINA_COMMIT = "8eb40404f4f45608acb3b01427587ac049f27c1f"
VINA_BASIC = f"https://raw.githubusercontent.com/forlilab/AutoDock-Vina/{VINA_COMMIT}/example/basic_docking"
DUDE_ABL1 = "https://dude.docking.org/targets/abl1"
BOX = {"center": [15.190, 53.903, 16.917], "size": [20.0, 20.0, 20.0]}


def fetch(url, destination):
    if not destination.exists():
        with urlopen(url, timeout=60) as source:
            data = source.read(64 * 1024 * 1024 + 1)
        if len(data) > 64 * 1024 * 1024:
            raise ValueError(f"asset exceeds size limit: {url}")
        atomic_bytes(destination, data)
    return {"url": url, "sha256": digest(destination)}


def first_sdf(archive, directory, identifier, count):
    """Take the first count distinct record titles in published file order."""
    records = {}
    with gzip.open(archive, "rb") as stream:
        block = []
        for line in stream:
            block.append(line)
            if line.rstrip() != b"$$$$":
                continue
            title = block[0].decode("ascii").strip()
            if not re.fullmatch(r"[A-Za-z0-9_-]{1,80}", title):
                raise ValueError(f"unsupported SDF title {title!r}")
            name = f"{identifier}-{title}"
            if name not in records:
                atomic_bytes(directory / f"{name}.sdf", b"".join(block))
                records[name] = identifier
                if len(records) == count:
                    return records
            block.clear()
    raise ValueError(f"could not find {count} unique titles in {archive}")


def prepare_fixtures(directory, actives, decoys, exhaustiveness):
    if not 1 <= actives <= 1000 or not 1 <= decoys <= 1000:
        raise ValueError("public pilot takes 1–1000 compounds of each class")
    directory.mkdir(parents=True, exist_ok=True)
    native = directory / "redock-ligands"
    native.mkdir(exist_ok=True)
    panel = directory / f"panel-{actives}-{decoys}"
    panel.mkdir(exist_ok=True)
    sources = {}
    for name, url in {
        "receptor.pdbqt": f"{VINA_BASIC}/solution/1iep_receptor.pdbqt",
        "receptorH.pdb": f"{VINA_BASIC}/data/1iep_receptorH.pdb",
        "reference.sdf": f"{VINA_BASIC}/data/1iep_ligand.sdf",
    }.items():
        sources[name] = fetch(url, directory / name)
    sources["imatinib.pdbqt"] = fetch(
        f"{VINA_BASIC}/solution/1iep_ligand.pdbqt", native / "imatinib.pdbqt"
    )
    labels = {}
    for kind, count in (("active", actives), ("decoy", decoys)):
        name = kind + "s_final.sdf.gz"
        sources[name] = fetch(f"{DUDE_ABL1}/{name}", directory / name)
        labels.update(first_sdf(directory / name, panel, kind, count))
    # The tutorial PDB starts with a hydrogen from a later residue. Restore
    # atom-serial ordering without changing coordinates or the prepared fixture.
    raw = (directory / "receptorH.pdb").read_text().splitlines(keepends=True)
    atoms = [line for line in raw if line.startswith(("ATOM  ", "HETATM"))]
    header = [
        line for line in raw if not line.startswith(("ATOM  ", "HETATM", "TER", "END"))
    ]
    ordered = directory / "receptor-serial.pdb"
    atomic_bytes(
        ordered,
        (
            "".join(header + sorted(atoms, key=lambda line: int(line[6:11]))) + "END\n"
        ).encode(),
    )
    sources[ordered.name] = {
        "sha256": digest(ordered),
        "derived_from": "receptorH.pdb",
        "method": "restore_atom_serial_order",
    }
    atomic_bytes(directory / f"{panel.name}-labels.json", encoded(labels))
    atomic_bytes(
        directory / "sources.json",
        encoded(
            {
                "vina_example": VINA_COMMIT,
                "dude_target": "ABL1",
                "panel": sorted(labels),
                "assets": sources,
            }
        ),
    )
    atomic_bytes(
        directory / "redock.json",
        encoded({**BOX, "exhaustiveness": 32, "timeout_seconds": 600}),
    )
    atomic_bytes(
        directory / f"{panel.name}.json",
        encoded({**BOX, "exhaustiveness": exhaustiveness, "num_modes": 5}),
    )
    return {"directory": str(directory), "panel": str(panel), "labels": len(labels)}


def redock(reference, pose, limit):
    from meeko import PDBQTMolecule, RDKitMolCreate
    from rdkit import Chem
    from rdkit.Chem import rdMolAlign

    ref = Chem.SDMolSupplier(str(reference), removeHs=True)[0]
    if ref is None:
        raise ValueError("could not parse reference ligand")
    [mol] = RDKitMolCreate.from_pdbqt_mol(
        PDBQTMolecule.from_file(str(pose), skip_typing=True)
    )
    predictions = Chem.RemoveHs(mol)
    # Compare the heavy-atom graph independent of formal charge, then retain the
    # original receptor coordinate frame when finding symmetric atom mappings.
    reference_graph = Chem.Mol(ref)
    for graph in (reference_graph, predictions):
        for atom in graph.GetAtoms():
            atom.SetFormalCharge(0)
            atom.SetNumExplicitHs(0)
    values = [
        rdMolAlign.CalcRMS(predictions, reference_graph, prbId=conf.GetId(), refId=0)
        for conf in predictions.GetConformers()
    ]
    if not values or not all(math.isfinite(value) for value in values):
        raise ValueError("could not compare docked and crystallographic coordinates")
    return {
        "top_pose_heavy_atom_rmsd_angstrom": values[0],
        "minimum_pose_heavy_atom_rmsd_angstrom": min(values),
        "pose_count": len(values),
        "heavy_atoms": predictions.GetNumHeavyAtoms(),
        "threshold_angstrom": limit,
        "passed": values[0] <= limit,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_subparsers(dest="command", required=True)
    data = modes.add_parser("fetch")
    data.add_argument("directory", type=Path)
    data.add_argument("--actives", type=int, default=8)
    data.add_argument("--decoys", type=int, default=8)
    data.add_argument("--exhaustiveness", type=int, default=8)
    check = modes.add_parser("redock")
    check.add_argument("reference", type=Path)
    check.add_argument("pose", type=Path)
    check.add_argument("--threshold", type=float, default=2.0)
    args = parser.parse_args()
    if args.command == "fetch":
        result = prepare_fixtures(
            args.directory, args.actives, args.decoys, args.exhaustiveness
        )
    else:
        result = redock(args.reference, args.pose, args.threshold)
    print(json.dumps(result, indent=2))
    return 0 if result.get("passed", True) else 1


if __name__ == "__main__":
    raise SystemExit(main())
