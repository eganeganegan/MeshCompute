# Distributed molecular screening

Run rigid-receptor virtual screens with AutoDock Vina on ARM64 macOS and x86-64 Linux. The application uses the existing MeshCompute CLI, native task leases, and verified artifact service. It keeps per-ligand scheduling and scientific outputs in its own run directory. Python 3.11 or later is required. Workers need an independently installed, native AutoDock Vina matching the version in the dataset manifest, plus the same reviewed copy of the worker script.

## Prepare inputs

Supply one curated rigid receptor PDBQT and one PDBQT per ligand. Alternatively, use a curated hydrogen-containing receptor PDB and single-conformer ligand SDF files with the optional Meeko dependencies. For SDF, the preparer adds explicit hydrogens to the given 3D conformer using RDKit and lets Meeko assign PDBQT atom types and charges. Choose protonation states, conformers, chain selection, cofactors, and docking box before launching a screen. Ligand filenames supply stable IDs and should represent distinct prepared states.

```sh
app=apps/molecular-screening
python3 -m venv /tmp/screen-prep
. /tmp/screen-prep/bin/activate
python -m pip install -r "$app/requirements-prep.txt"
python "$app/public_data.py" fetch /tmp/abl1 --exhaustiveness 2
python "$app/screen.py" prepare \
  --receptor /tmp/abl1/receptor.pdbqt --ligands /tmp/abl1/panel-8-8 \
  --config /tmp/abl1/panel-8-8.json --labels /tmp/abl1/panel-8-8-labels.json \
  --source-record /tmp/abl1/sources.json --output /tmp/abl1/panel
python "$app/screen.py" prepare \
  --receptor /tmp/abl1/receptor.pdbqt --ligands /tmp/abl1/redock-ligands \
  --config /tmp/abl1/redock.json --source-record /tmp/abl1/sources.json \
  --output /tmp/abl1/redock
```

The manifest records the input and prepared SHA-256 hashes, preparation tools, labels, search box, Vina version, exhaustiveness, number of modes, energy range, seed, and timeout. Set `center` and `size` to three numbers in ångströms in the config JSON. The production search defaults are Vina 1.2.7, exhaustiveness 8, 9 modes, and a 3 kcal/mol energy range. Prepared PDBQT inputs can be packed with the standard library alone. The preparation path stops on an invalid molecule and identifies its source file.

The public pilot draws the first eight distinct published records in each class from DUD-E ABL1. It uses the upstream 1IEP receptor and search box across every throughput case. The pilot is a fixed workload for comparing scheduling policies. The cognate imatinib control uses the Vina tutorial's prepared files and exhaustiveness 32. The generated `receptor-serial.pdb` is available to exercise the raw receptor conversion path. The fixture script restores the tutorial PDB's atom-serial ordering while retaining the coordinates. [Vina basic docking](https://autodock-vina.readthedocs.io/en/latest/docking_basic.html), [DUD-E ABL1](https://dude.docking.org/targets/abl1/).

## Deploy and run

Build Mesh with `cargo build --locked --workspace`. Install Vina from its release for the local architecture on each worker. Install `screen_worker.py` as `mesh-screen-worker` at the same absolute path on each worker. Put its directory and the native Vina binary on the worker daemon's PATH. The probe verifies the platform, Vina version, and binary and script digests. [AutoDock Vina releases](https://github.com/forlilab/AutoDock-Vina/releases/tag/v1.2.7).

```sh
install -m 755 apps/molecular-screening/screen_worker.py /your/shared/path/mesh-screen-worker
/your/shared/path/mesh-screen-worker --probe

mesh worker start --name host-a --labels screening,host-a \
  --identity /your/worker.identity --execution-policy /your/execution.json \
  --probe-executables mesh-screen-worker,vina \
  --cpu-slots 4 --max-concurrency 4 --cache-dir /your/screen-cache
```

Use an enrolled worker and an authenticated controller. For remote workers, configure mutual TLS and grant the operator and worker the exact absolute runner command. Select a dedicated pool label and a unique label matching each worker name. Give each daemon its own identity and cache, and set its CPU and memory budgets to match the host resources available to it. Keep the installed runner and Vina executable operator-managed. See the [native runtime guide](../../docs/design/native-runtime.md) and [security operations](../../docs/operations.md).

```sh
python apps/molecular-screening/screen.py run /tmp/abl1/panel \
  --run-dir /tmp/run-abl1 --pool screening --policy locality \
  --runner /your/shared/path/mesh-screen-worker --cpus 1 --memory-mib 256
```

The driver inherits the standard `MESH_*` connection environment and accepts an explicit `--mesh` path or `--controller` URL.

| Policy | Dispatch |
| --- | --- |
| `static` | Sends fixed-size batches to eligible worker labels in sorted round-robin order. |
| `adaptive` | Sizes batches from recent per-worker ligand durations and fills the advertised CPU and concurrency budgets. |
| `locality` | Sizes batches from observed pool durations and lets Mesh place jobs using artifact residency and transfer estimates. |

All modes stage the receptor by one shared digest. Worker caches reuse the receptor and any recurring ligand bytes. Each ligand is a separate seeded Vina process with an explicit reserved CPU count, so changing batch size or worker order leaves its search settings and seed reproducible. Keep the same CPU count, executable build, and platform for score-sensitive comparisons. In the measured pilot, distinct native builds produced different poses and affinities at the same seed. This release uses the CPU Vina implementation.

## Recover and inspect

Rerun the same command with the same dataset and run directory after interruption. Accepted submissions are reconciled by their recorded jobs and idempotency keys. The driver retains successful ligand results and schedules only failed ligands within their application retry budgets. Native job leases can also retry an interrupted batch. A queued assignment that exceeds its timeout is cancelled before the ligand budget is advanced. Retried native computations may execute more than once, with only the accepted artifact result imported into the run.

The output directory contains the per-ligand SQLite ledger, verified batch JSON, individual multi-model PDBQT files, `ranking.csv`, and `summary.json`. Ranking uses the lowest native Vina affinity in kcal/mol and a stable ligand-ID tie break. Use the `best_model` column to locate that pose. Terminal ligand failures remain visible and the CLI exits with status 2 if any ligand exhausts its budget. Vina's score is a ranking signal for this protocol. A single screen provides no calibrated binding-affinity estimate. CHARMM rescoring is outside this release.

## Validate and benchmark

```sh
python -m unittest discover -s apps/molecular-screening -v
python apps/molecular-screening/verify.py /tmp/abl1/redock \
  --mesh target/debug/mesh --vina /path/to/vina
python apps/molecular-screening/public_data.py redock \
  /tmp/abl1/reference.sdf /tmp/redock-run/poses/imatinib.pdbqt
```

The recovery integration kills the driver after a real submission, then resumes the run containing a valid ligand and an injected invalid atom type. The validation program checks symmetry-aware, unaligned heavy-atom RMSD in the receptor coordinate frame against the crystallographic reference. Its top-pose acceptance threshold is 2 Å.

Use `benchmark.py` on an existing cluster and pass `--case NAME:POLICY:POOL[:worker,worker]` for each scenario. It rotates case order across repetitions, captures wall-clock throughput and transfer counters, and checks seeds and hashes against the first case. It also records affinity deltas and per-job batch sizes. Pool caches persist across cases, so the output describes a shared-cluster steady-use pilot with cache history. For the two-host mTLS provisioning script and benchmark topology, run `python apps/molecular-screening/lan.py --help`.

See the [recorded validation and throughput measurements](../../docs/benchmarks/molecular-screening.md).
