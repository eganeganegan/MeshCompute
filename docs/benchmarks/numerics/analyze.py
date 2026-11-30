#!/usr/bin/env python3
"""Summarize recorded timings; never substitute a remote reference host's timings."""
import argparse
import gzip
import json
from pathlib import Path
import statistics


def load(path):
    return json.loads(gzip.decompress(path.read_bytes()) if path.suffix == ".gz" else path.read_text())


def median(values):
    return statistics.median(values) if values else 0


def summarize(report):
    rows = []
    baseline = {}
    for trial in report["trials"]:
        if trial["ranks"] == 1:
            for record in trial["serial"]:
                case = record["case"]
                baseline[(case["operation"], case.get("precision", "f64"))] = record
    for trial in report["trials"]:
        for i, record in enumerate(trial["records"]):
            case = record["case"]
            op, n, precision = case["operation"], case["size"], case.get("precision", "f64")
            ranks = trial["ranks"]
            serial = trial["serial"][i]["p50_ns"]
            distributed = record["p50_ns"]
            metrics = [r["metrics"] for r in record["rank_records"]]
            communication = median([max(m[s]["communication_ns"] for m in metrics) for s in range(len(metrics[0]))])
            staging = median([max(m[s]["staging_ns"] for m in metrics) for s in range(len(metrics[0]))])
            traffic = median([sum(m[s]["sent_frame_bytes"] for m in metrics) for s in range(len(metrics[0]))])
            trusted = record.get("trusted_single_node", {}).get("p50_ns") if report.get("reference_timing_comparable") else None
            mpi1 = next((r["p50_ns"] for r in trial.get("mpi", []) if r["case_index"] == i and r["ranks"] == 1), None)
            mpi = next((r["p50_ns"] for r in trial.get("mpi", []) if r["case_index"] == i and r["ranks"] == ranks), None)
            row = dict(operation=op, size=n, precision=precision, ranks=ranks, distributed_ns=distributed, serial_rust_ns=serial,
                       speedup_rust=serial/distributed, efficiency_rust=serial/distributed/ranks,
                       trusted_ns=trusted, mpi_one_ns=mpi1, mpi_ns=mpi,
                       speedup_trusted=trusted/distributed if trusted else None,
                       speedup_mpi_one=mpi1/distributed if mpi1 else None,
                       communication_ns=communication, communication_fraction=communication/distributed,
                       staging_ns=staging, sent_frame_bytes=traffic,
                       effective_frame_bandwidth_bytes_s=traffic/(distributed/1e9),
                       validation=record.get("validation"), tuning=case.get("tuning", {}))
            if report["suite"] == "weak":
                base = baseline.get((op, precision))
                if base:
                    exponent = 3 if op == "matmul" else 2 if op in {"matvec", "transpose", "cg", "jacobi", "nbody"} else 1
                    row.update(weak_base_size=base["case"]["size"], weak_efficiency_rust=base["p50_ns"]/distributed,
                               weak_work_per_rank_ratio=(n/base["case"]["size"])**exponent/ranks)
            rows.append(row)
    return rows


def markdown(report, rows):
    lines = [f'Source `{report["environment"]["revision"]}`; {report["suite"]}; {report["transport"]}.', "",
             "Speedup and efficiency use the separately timed serial Rust implementation on the launching host. CPU time includes allocations and communication; startup, calibration, input preparation and final result assembly are excluded. Network time is measured wait time, including synchronization. Overlapped measurements can sum above elapsed time. Fractions are not an isolated physical network penalty.", "",
             "| Operation | Size | Precision | P | Distributed ms | Serial ms | Speedup | Efficiency | Comm % | Staging ms | Sent KiB | Trusted ms | MPI P ms |",
             "|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|"]
    for r in rows:
        trusted = r["trusted_ns"] if r["trusted_ns"] else r["mpi_one_ns"]
        lines.append(f'| {r["operation"]} | {r["size"]} | {r["precision"]} | {r["ranks"]} | {r["distributed_ns"]/1e6:.4f} | {r["serial_rust_ns"]/1e6:.4f} | {r["speedup_rust"]:.3f} | {r["efficiency_rust"]:.3f} | {100*r["communication_fraction"]:.1f} | {r["staging_ns"]/1e6:.4f} | {r["sent_frame_bytes"]/1024:.2f} | {trusted/1e6 if trusted else 0:.4f} | {r["mpi_ns"]/1e6 if r["mpi_ns"] else 0:.4f} |')
    lines += ["", "Trusted ms uses same-host NumPy/SciPy when present, otherwise the same-host MPI/BLAS one-rank result; 0 denotes unavailable. A speedup below one means distribution was slower."]
    if report["suite"] == "weak":
        lines += ["", "| Operation | Precision | P | Size | Actual work/rank vs base | Weak efficiency vs serial base |", "|---|---|---:|---:|---:|---:|"]
        for r in rows:
            if "weak_efficiency_rust" in r:
                lines.append(f'| {r["operation"]} | {r["precision"]} | {r["ranks"]} | {r["size"]} | {r["weak_work_per_rank_ratio"]:.4f} | {r["weak_efficiency_rust"]:.4f} |')
    return "\n".join(lines)+"\n"


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("report", type=Path)
    p.add_argument("--output", type=Path, required=True)
    p.add_argument("--json", type=Path)
    args = p.parse_args()
    report = load(args.report)
    rows = summarize(report)
    args.output.write_text(markdown(report, rows))
    if args.json:
        args.json.write_text(json.dumps(rows, indent=2)+"\n")
