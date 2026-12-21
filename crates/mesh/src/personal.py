"""Small, bounded array driver over the authenticated Mesh CLI."""

import argparse
import collections
import hashlib
import json
import math
import os
import shlex
import subprocess
import sys
import tempfile
import time
from pathlib import Path


def save(path, data):
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False, mode="w") as f:
        json.dump(data, f, indent=2, allow_nan=False)
    os.replace(f.name, path)


def key(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True).encode()).hexdigest()


def file_id(path):
    with path.open("rb") as f:
        h = hashlib.sha256()
        for chunk in iter(lambda: f.read(1048576), b""):
            h.update(chunk)
        return "sha256:" + h.hexdigest()


def rpc(*args):
    result = subprocess.run([binary, *map(str, args)], capture_output=True, check=False)
    if result.returncode:
        raise RuntimeError(result.stderr.decode(errors="replace").strip())
    return result.stdout if args[0] == "stdout" else json.loads(result.stdout)


def discover(program):
    workers = {}
    skipped = {}
    for node in rpc("nodes", "--limit", "100"):
        caps = node["capabilities"]
        tag = node["name"] + "@" + node["id"][:8]
        exe = (caps.get("hardware") or {}).get("programs", {}).get(program)
        if (
            not node["online"]
            or node["mode"] != "enabled"
            or node["health"] != "healthy"
        ):
            skipped[tag] = "offline, draining or suspect"
        elif not exe:
            skipped[tag] = "missing executable or probe"
        elif not exe["allowed"]:
            skipped[tag] = "worker execution policy denied " + exe["path"]
        elif not exe["pin"]:
            skipped[tag] = "restart with --probe-executables " + program
        else:
            c = caps["capacity"]
            cache = caps.get("cache") or {}
            workers[node["id"]] = {
                "name": node["name"],
                "tag": tag,
                "program": exe,
                "os": caps["os"],
                "arch": caps["arch"],
                "slots": min(c["cpu_slots"], c["max_concurrency"]),
                "active": node["active_attempts"],
                "cache": cache,
            }
    return workers, skipped


def estimate(w, item):
    cache = w["cache"]
    hit = any(a["digest"] == item["digest"] for a in cache.get("artifacts", []))
    if hit:
        return w["ms"]
    return (
        w["ms"]
        + (cache.get("latency_ms") or 5)
        + 1000
        * (item["size"] + cache.get("active_transfer_bytes", 0))
        / (cache.get("bandwidth_bytes_per_second") or 33554432)
    )


def allocate(workers, items):
    if not workers or any(w["ms"] is None for w in workers.values()):
        return None, []
    lanes = {
        (i, n): w["ms"] if n < w["active"] else 0
        for i, w in workers.items()
        for n in range(w["slots"])
    }
    queue = []
    makespan = 0
    for item in items:
        finish, lane = min(
            (delay + estimate(workers[k[0]], item), k) for k, delay in lanes.items()
        )
        makespan = max(makespan, finish)
        lanes[lane] = finish
        queue.append((lane[0], item))
    return round(makespan, 2), queue


def plan(workers, items, local):
    here = {i: w for i, w in workers.items() if i == local}
    away = {i: w for i, w in workers.items() if i != local}
    baseline, local_jobs = allocate(here, items)
    remote, remote_jobs = allocate(away, items)
    mixed, jobs = allocate(workers, items)
    chosen = mixed
    reason = "earliest predicted finish"
    if remote is not None and (mixed is None or remote < mixed):
        chosen, jobs = remote, remote_jobs
    if baseline is not None and (
        chosen is None or baseline - chosen < max(100, baseline * 0.1)
    ):
        chosen, jobs = baseline, local_jobs
        reason = "local within 10% or 100 ms"
    unknown = [i for i, w in workers.items() if w["ms"] is None and not w["active"]]
    if not jobs or (unknown and len(items) > 1):
        order = sorted(unknown or workers, key=lambda i: (i != local, i))[:4]
        chosen = None
        jobs = list(zip(order, items))
        reason = "unknown timing, calibrate with real inputs"
    return {
        "local_ms": baseline,
        "remote_ms": remote,
        "mixed_ms": mixed,
        "chosen_ms": chosen,
        "reason": reason,
        "selected": sorted({workers[i]["tag"] for i, _ in jobs}),
    }, jobs


def submit(a, w, item):
    if item["digest"] not in uploaded:
        artifact = rpc("artifact", "put", item["path"])
        if artifact["digest"] != item["digest"]:
            raise ValueError("input changed during upload")
        uploaded.add(item["digest"])
    exe = w["program"]
    args = [
        "submit",
        "--any-platform",
        "--cpus",
        "1",
        "--requires",
        a.cmd[0],
        "--labels",
        exe["pin"],
        "--input",
        item["digest"] + "=input.dat",
    ]
    if a.output:
        args += ["--output", a.output]
    return rpc(
        *args,
        "--",
        exe["path"],
        *[s.replace("{input}", "input.dat") for s in a.cmd[1:]],
    )["id"]


def collect(a, job, path):
    if a.output:
        rpc(
            "artifact", "get", job["outputs"][0]["artifact"]["digest"], "--output", path
        )
    else:
        path.write_bytes(rpc("stdout", job["id"]))


def optimize(a, workers, items, local, root, history, manifest):
    started = time.monotonic()
    pending = items.copy()
    running = {}
    counts = collections.Counter()
    failed = 0
    first = True
    last_status = None
    timed_out = set()
    while pending or running:
        live, skip = discover(a.cmd[0])
        pool = {}
        for i, w in workers.items():
            if i not in timed_out and i in live and live[i]["program"] == w["program"]:
                w.update(live[i])
                w["active"] = max(
                    w["active"], sum(k == i for k, _, _ in running.values())
                )
                pool[i] = w
        if pending and pool:
            preview, jobs = plan(pool, pending, local)
            if first:
                manifest["initial_plan"] = preview
            if first or manifest.get("plan") != preview:
                manifest["plan"] = preview
                if not a.json and last_status != (
                    preview["reason"],
                    preview["selected"],
                ):
                    last_status = (preview["reason"], preview["selected"])
                    print(preview["reason"], ", ".join(preview["selected"]), flush=True)
                    for label in ("local", "remote", "mixed", "chosen"):
                        value = preview[label + "_ms"]
                        print(
                            label,
                            "unknown" if value is None else f"{value:.0f} ms",
                            flush=True,
                        )
            first = False
            if a.dry_run:
                return True
            for i, item in jobs:
                w = pool[i]
                if w["active"] >= w["slots"]:
                    continue
                try:
                    job = submit(a, w, item)
                except RuntimeError as error:
                    if "PermissionDenied" not in str(error):
                        raise
                    timed_out.add(i)
                    manifest["skipped"][w["tag"]] = (
                        "controller denied " + w["program"]["path"]
                    )
                    if not a.json:
                        print(manifest["skipped"], file=sys.stderr)
                    break
                item["jobs"].append(job)
                pending.remove(item)
                running[job] = (i, item, time.monotonic())
                w["active"] += 1
                save(root / "manifest.json", manifest)
        if not pool and not running:
            for item in pending:
                item.update(state="unassigned")
            failed += len(pending)
            manifest.update(
                failed=failed, elapsed_s=time.monotonic() - started, unavailable=skip
            )
            if root:
                save(root / "manifest.json", manifest)
            break
        time.sleep(0.15)
        for jid, (i, item, since) in list(running.items()):
            job = rpc("inspect", jid)
            if job["state"] == "queued":
                if i in pool and time.monotonic() - since < 30:
                    continue
                timed_out.add(i)
                job = rpc("cancel", jid)
            if job["state"] in ("running", "cancelling", "queued"):
                continue
            del running[jid]
            if (
                job["state"] == "lost"
                or (job["state"] == "cancelled" and i in timed_out)
            ) and len(item["jobs"]) < a.attempts:
                pending.append(item)
                continue
            item.update(
                state=job["state"], worker=job["worker_id"], result=job["result"]
            )
            if job["state"] == "succeeded" and job["worker_id"] == i:
                w = workers[i]
                duration = max(1, job["result"]["duration_ms"])
                w["ms"] = (
                    duration if w["ms"] is None else 0.6 * duration + 0.4 * w["ms"]
                )
                save(history / w["program"]["pin"], [time.time(), w["ms"]])
                counts[w["tag"]] += 1
                path = root / str(item["index"])
                try:
                    collect(a, job, path)
                    item["output"] = str(path)
                except RuntimeError as error:
                    item["error"] = str(error)
                    failed += 1
            else:
                failed += 1
            manifest.update(
                counts=dict(counts),
                failed=failed,
                elapsed_s=round(time.monotonic() - started, 3),
            )
            save(root / "manifest.json", manifest)
            if not a.json:
                if "output" not in item:
                    print(
                        item["path"], item.get("error", item["result"]), file=sys.stderr
                    )
                print(
                    f"{len(items) - len(pending) - len(running)}/{len(items)} job {jid} {item['state']}",
                    flush=True,
                )
    return failed == 0


def numbers(data):
    values = [float(v) for v in data.split()]
    if not values or not all(map(math.isfinite, values)):
        raise ValueError("empty or nonfinite result")
    return values


def compare(ref, data, tol):
    if not ref or not data:
        raise ValueError("empty output")
    if tol is None:
        return ref == data, None
    x, y = numbers(ref), numbers(data)
    if len(x) != len(y):
        raise ValueError("shape mismatch")
    delta = max(abs(a - b) for a, b in zip(x, y))
    if not math.isfinite(delta):
        return False, None
    return delta <= tol, delta


def verify(a, workers, items, root, report):
    refs = [i for i, w in workers.items() if w["name"] == a.reference]
    if len(refs) != 1:
        raise ValueError("reference missing or ambiguous")
    ref = refs[0]
    by_digest = {x["digest"]: x for x in items}
    sample = [by_digest[d] for d in sorted(by_digest)[: a.samples]]
    report.update(
        sample=sample,
        reference_id=ref,
        checks={},
        warning="Sample agreement cannot guarantee other inputs or scientific correctness. Libraries and interpreter versions unknown.",
    )
    if not a.json:
        print(
            report["warning"],
            "\nReference",
            a.reference,
            "\nWorker  completed  status  max deviation  example",
        )
    answers = {}
    for i in [ref, *sorted(set(workers) - {ref})]:
        w = workers[i]
        row = {
            "status": "PASS",
            "completed": 0,
            "max_delta": None,
            "example": None,
            "jobs": [],
            "program": w["program"],
            "name": w["name"],
            "os": w["os"],
            "arch": w["arch"],
        }
        report["checks"][i] = row
        for item in sample:
            try:
                jid = submit(a, w, item)
                row["jobs"].append(jid)
                start = time.monotonic()
                while True:
                    job = rpc("inspect", jid)
                    if job["state"] == "queued" and time.monotonic() - start > 30:
                        rpc("cancel", jid)
                        raise ValueError("queue timeout")
                    if job["state"] not in ("running", "queued", "cancelling"):
                        break
                    time.sleep(0.15)
                if job["state"] != "succeeded" or job["worker_id"] != i:
                    raise ValueError(str(job["result"]))
                path = root / (i + "-" + str(item["index"]))
                collect(a, job, path)
                data = path.read_bytes()
                if i == ref:
                    compare(data, data, a.tolerance)
                    answers[item["digest"]] = data
                ok, delta = compare(answers[item["digest"]], data, a.tolerance)
                row["completed"] += 1
                if delta is not None:
                    row["max_delta"] = max(row["max_delta"] or 0, delta)
                if not ok:
                    row.update(status="FAIL", example=item["path"])
            except (KeyError, RuntimeError, ValueError, OSError) as e:
                row.update(status="INCOMPLETE", example=item["path"], error=str(e))
        if i != ref and report["checks"][ref]["status"] != "PASS":
            row["status"] = "INCOMPLETE"
        if not a.json:
            print(
                w["tag"],
                str(row["completed"]) + "/" + str(len(sample)),
                row["status"],
                row["max_delta"],
                row["example"],
                row.get("error", ""),
            )
    save(root / "manifest.json", report)
    return all(r["status"] == "PASS" for r in report["checks"].values())


def main(mode, args):
    os.umask(0o077)
    parser = argparse.ArgumentParser(
        prog="mesh " + mode,
        description="verify repeats work. Use side-effect-free programs only. Sample agreement does not guarantee correctness.",
    )
    parser.add_argument("--array", nargs="+", required=True, type=Path)
    parser.add_argument(
        "--output", help="one relative result filename instead of stdout"
    )
    parser.add_argument("--json", action="store_true")
    parser.add_argument(
        "--reference", default="mac", help="reference worker name (default mac)"
    )
    parser.add_argument("--samples", type=int, default=20)
    parser.add_argument("--tolerance", type=float)
    if mode == "optimize":
        parser.add_argument(
            "--verified-only",
            action="store_true",
            help="require a matching report, repeat reference, samples, output and tolerance flags",
        )
        parser.add_argument(
            "--dry-run", action="store_true", help="read only, no jobs or uploads"
        )
        parser.add_argument("--local", default="mac")
        parser.add_argument("--attempts", type=int, default=2)
    sep = args.index("--") if "--" in args else len(args)
    a = parser.parse_args(args[:sep])
    a.cmd = args[sep + 1 :]
    if not a.cmd or not any("{input}" in s for s in a.cmd[1:]):
        parser.error("expected -- PROGRAM '{input}'")
    if (
        a.samples < 1
        or (
            a.tolerance is not None
            and (not math.isfinite(a.tolerance) or a.tolerance < 0)
        )
        or not 1 <= getattr(a, "attempts", 1) <= 100
    ):
        parser.error("invalid samples, tolerance or attempts")
    if a.output is not None and (
        not a.output
        or Path(a.output).name != a.output
        or "," in a.output
        or a.output in ("..", "input.dat")
    ):
        parser.error("use one result filename")
    items = [
        {
            "index": n,
            "path": str(p.absolute()),
            "digest": file_id(p),
            "size": p.stat().st_size,
            "jobs": [],
        }
        for n, p in enumerate(a.array)
    ]
    state = Path(os.environ.get("MESH_HOME", Path.home() / ".mesh"))
    workload = [a.cmd, a.output, sorted(item["digest"] for item in items)]
    history = state / "timings" / key(workload)
    settings = {
        "workload": workload,
        "reference": a.reference,
        "samples": a.samples,
        "tolerance": a.tolerance,
        "version": 1,
    }
    report = state / "checks" / (key(settings) + ".json")
    workers, skipped = discover(a.cmd[0])
    if getattr(a, "verified_only", False):
        recheck = [
            "mesh",
            "verify",
            "--reference",
            a.reference,
            "--samples",
            str(a.samples),
            *(["--tolerance", str(a.tolerance)] if a.tolerance is not None else []),
            *(["--output", a.output] if a.output else []),
            "--array",
            *map(str, a.array),
            "--",
            *a.cmd,
        ]
        prior = json.loads(report.read_text()) if report.exists() else {}
        passed = {
            i: r["program"]
            for i, r in prior.get("checks", {}).items()
            if r["status"] == "PASS"
        }
        ref = prior.get("reference_id")
        if (
            prior.get("settings") != settings
            or ref not in workers
            or [i for i, w in workers.items() if w["name"] == a.reference] != [ref]
            or passed.get(ref) != workers[ref]["program"]
        ):
            raise ValueError("recheck with " + shlex.join(recheck))
        for i, w in list(workers.items()):
            if passed.get(i) != w["program"]:
                skipped[w["tag"]] = "missing PASS or changed executable"
                del workers[i]
    if not workers:
        raise ValueError(
            "no eligible worker. Check --probe-executables and execution policy: "
            + str(skipped)
        )
    dry = getattr(a, "dry_run", False)
    root = None
    if not dry:
        history.mkdir(parents=True, exist_ok=True)
        root = Path(tempfile.mkdtemp(prefix="mesh-results-", dir=Path.cwd()))
    manifest = {
        "settings": settings,
        "items": items,
        "skipped": skipped,
        "directory": str(root) if root else None,
    }
    if not a.json:
        print("Skipped", skipped, "Results", root, flush=True)
    if mode == "verify":
        report.parent.mkdir(parents=True, exist_ok=True)
        manifest.update(report=str(report))
        ok = verify(a, workers, items, root, manifest)
        save(report, manifest)
        if not a.json:
            print("Report", report)
    else:
        local = [i for i, w in workers.items() if w["name"] == a.local]
        if len(local) > 1:
            raise ValueError("ambiguous local worker")
        if not local:
            skipped[a.local] = (
                "local unavailable, start mesh worker start --name "
                + a.local
                + " with --probe-executables "
                + a.cmd[0]
            )
        for w in workers.values():
            path = history / w["program"]["pin"]
            t, ms = json.loads(path.read_text()) if path.exists() else (0, None)
            w["ms"] = ms if 0 <= time.time() - t < 86400 else None
        ok = optimize(
            a, workers, items, local[0] if local else None, root, history, manifest
        )
        if not a.json:
            print(
                "Elapsed",
                manifest.get("elapsed_s"),
                "counts",
                manifest.get("counts"),
                "failed",
                manifest.get("failed"),
                "skipped",
                skipped,
            )
    if a.json:
        print(json.dumps(manifest))
    return int(not ok)


if __name__ == "__main__":
    binary = sys.argv[1]
    uploaded = set()
    try:
        sys.exit(main(sys.argv[2], sys.argv[3:]))
    except (RuntimeError, ValueError, OSError) as e:
        sys.exit("mesh: " + str(e))
