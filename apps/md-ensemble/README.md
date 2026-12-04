# GROMACS ensemble molecular dynamics

Run many independent CPU simulations and coordinate analyses through Mesh. The Python 3.11+ application owns the ensemble and its lightweight JSON ledger. Mesh admits native jobs against worker capabilities and CPU or memory reservations. Each trajectory runs on one host with one thread-MPI rank. Convergence in this application means stability of an exploratory feature histogram.

## Installation and pilot

Install native thread-MPI GROMACS and Python independently on each worker. The runner is a single installed script. Put both executables on the worker daemon's PATH and install the runner at a common absolute path. The CPU adapter uses explicit OpenMP thread counts and CPU nonbonded and PME kernels. Use a dedicated worker label and an exact executable grant for remote TLS workers.

```sh
cargo build --locked --workspace
install -m 755 apps/md-ensemble/md_worker.py /your/bin/mesh-md-worker
/your/bin/mesh-md-worker probe
mesh worker start --name md-a --labels md \
  --probe-executables mesh-md-worker,gmx --cpu-slots 4 --max-concurrency 4
```

Configure the normal Mesh operator credentials and enrolled worker identities for remote jobs. See [native runtime setup](../../docs/design/native-runtime.md).

The public smoke system is AMBER99SB-ILDN alanine dipeptide in TIP3P water. The fixture script pins the source topology and starting coordinates and copies an explicit force-field directory into the immutable artifact. The examples include equal-budget fixed and adaptive ensembles, independent 295 and 310 K replicas, and three alchemical decoupling windows. [GROMACS Copernicus example](https://github.com/gromacs/copernicus/tree/e5418d32f951a0ae7ef5cd96e47f0bbbfef84000/examples/msm/alanine-dipeptide-msm)

```sh
python3 apps/md-ensemble/fixture.py /tmp/md-fixture \
  --forcefield /path/to/gromacs/share/gromacs/top/amber99sb-ildn.ff
python3 apps/md-ensemble/ensemble.py run /tmp/md-fixture/system /tmp/md-fixture/adaptive.json \
  --pool md --runner /your/bin/mesh-md-worker --run-dir /tmp/md-adaptive \
  --parallel 4 --cpus 1 --memory-mib 256
```

For a custom system, package `start.gro`, `topol.top`, `base.mdp`, and local force-field and topology includes with `ensemble.py prepare SOURCE DESTINATION`. Curate the physical model before submitting. Plans specify a root seed, temperature conditions, replicas per initial and subsequent epoch, step and frame intervals, optional lambda states, and 1–based atom quadruplets for dihedrals. The first GROMACS adapter accepts zero-origin `md` or `sd` runs in periodic cells with one System temperature group. It manages velocity generation, temperature assignment, duration, output cadence, and seeds explicitly. Lambda windows additionally require a physically specified A/B topology or decoupling configuration. Their simulation artifacts contain native DHDL series for separate overlap, equilibration, and free-energy analysis.

## Recovery and analysis

Rerun the same command after driver interruption. The ledger durably binds Mesh submission keys to replica and analysis IDs. The engine publishes an atomic checkpoint bundle at each completed block. It retains the native checkpoint, trajectory prefix, energies, effective MDP, expanded topology, and run input. Mesh restores only compatible platform and backend candidates. The adapter also checks the original specification, worker script, GROMACS build identity and library hash, and checkpoint step. Consider checkpoint transfer size when choosing block intervals. Full-prefix snapshots grow with the trajectory; the first adapter bounds each archive to 512 MiB.

Each completed simulation produces a verified bundle. Mesh dispatches a separate analysis job that reads the portable XTC coordinate blocks, removes shared boundary frames, and computes periodic dihedrals with minimum-image bonds. It rejects missing or out-of-order frames. The application returns native trajectory and analysis digests in `state.json`; use `mesh artifact get DIGEST --output FILE` to retrieve them. A failed trajectory or analysis stops advancement to the next sampling epoch after current work settles.

Adaptive rounds use fixed periodic angular bins, pick an observed medoid proxy nearest each selected bin's center, and allocate a limited next-round budget to underrepresented occupied bins. Each child starts from the selected coordinates with newly seeded velocities. The framework keeps temperatures and lambda states separate. It records coordinate source, parent step, ancestral root, input and force-field hashes, and worker builds.

The report includes aggregate simulated ns/day, observed bins and bins per simulated ns, per-worker committed slot time, and an ancestral-root bootstrap for exploratory visitation fractions. Jensen–Shannon divergence compares successive epoch histograms. The reported convergence time requires two successive comparisons at or below the configured threshold. This coverage experiment does not estimate equilibrium populations, kinetics, or converged ΔG. Energy stays unavailable without a compatible energy measurement. See the separate [replica exchange and asynchronous sampling investigation](../../docs/design/md-sampling-investigation.md).

## Validate

```sh
python3 -m unittest discover -s apps/md-ensemble -v
python3 apps/md-ensemble/lab.py reference /tmp/md-fixture --mesh target/debug/mesh --output /tmp/md-reference
python3 apps/md-ensemble/lab.py recovery /tmp/md-fixture --mesh target/debug/mesh --output /tmp/md-recovery
python3 apps/md-ensemble/lab.py pilot --help
```

The reference check compares the distributed trajectory with a direct GROMACS run from the same physical setup and seed. The recovery check interrupts a real Mesh worker after a bundle is published, requires resumption on another worker, and verifies complete-frame coverage. The LAN pilot can provision an ephemeral mTLS cluster using SSH and runs the same workload with single-worker, mixed fixed, and mixed adaptive allocations.

See the [native validation and LAN pilot measurements](../../docs/benchmarks/md-ensemble.md).
