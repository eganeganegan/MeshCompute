# Distributed AutoDock Vina verification

Measured December 2, 2026, at application revision `c2f41c36f9ed9de9a215d0d0973d85e567fb7490`. The controller and operator ran on an Apple M4 with 10 logical CPUs, macOS 27.0.1 (26A434), Darwin 27.0.0 arm64, Rust 1.98.0 (88d9e12ae), Cargo 1.98.0 (797e8a9bc), and Python 3.11.9. The remote host was an AMD Ryzen 7 8845HS with 16 logical CPUs, Linux Mint 22.3, kernel 7.0.0-43-generic x86-64, Rust 1.100.1 (20ddd0171), Cargo 1.100.1 (3acc79c0c), and Python 3.12.3. The hosts communicated over authenticated gRPC with mutual TLS on the LAN. The Mac was on battery and Linux was on AC.

## Input and executable identity

The inputs used the AutoDock Vina tutorial's rigid 1IEP receptor and docking box centered at (15.190, 53.903, 16.917) Å with 20 Å edges. The throughput panel contains the first eight distinct active records and eight distinct decoys in the ABL1 download order, with RDKit hydrogens and Meeko PDBQT conversion. Exhaustiveness 2 and five modes were held fixed for that throughput pilot. All Vina runs used the native Vina scoring function, a 3 kcal/mol energy range, and one logical CPU per ligand. [AutoDock Vina basic docking](https://autodock-vina.readthedocs.io/en/latest/docking_basic.html), [DUD-E ABL1](https://dude.docking.org/targets/abl1/).

| Item | SHA-256 |
| --- | --- |
| 1IEP prepared receptor | `f13cf3b36f61d87c3b58983e0b8ecf1c3456a685eb86dfe9ccfb139c7bdc2586` |
| DUD-E actives SDF gzip | `151e099a1939348a427f6d263386d852f1a30e01040eed7d75dc28feaf9c9f2b` |
| DUD-E decoys SDF gzip | `be48fc1fbff68fc4fbe1a584aa6c5c8c629a879d3f2603f40f9d045502600071` |
| Prepared throughput manifest | `f4a8328950c2b4f0659ea4a23eb87abf48fed5353f854ee5ce99edff66a5495a` |
| Prepared redocking manifest | `628f4b67f9b7c9dc870a0f8119a8a6553d637ff0c5c9d4f3531c7e9e38c960a4` |
| Vina 1.2.7 Mach-O ARM64 | `823c2bbacf26d72183861322345f0a89736aca66c8e81054c66f93af5ad623f1` |
| Vina 1.2.7 ELF x86-64 | `f31f774f723bba7bbe6e9d1c47577020eea9a8da16424284c043d22593570644` |

## Scientific controls and recovery

Redocking used the deposited imatinib conformation, the tutorial's exhaustiveness 32, up to nine modes, and derived seed 216761357. All three workers returned five poses for the 37-heavy-atom ligand. Symmetry-aware top-pose RMSD in the original receptor coordinate frame passed the 2 Å cutoff on both architectures.

| Worker | Top-pose RMSD (Å) | Vina affinity (kcal/mol) | Vina process time (s) |
| --- | ---: | ---: | ---: |
| macOS ARM64 | 0.375 | −13.285 | 115.78 |
| Linux x86-64 worker A | 0.359 | −13.216 | 208.23 |
| Linux x86-64 worker B | 0.359 | −13.216 | 207.03 |

The Linux workers produced identical imatinib pose hashes. The ARM64 build emitted different coordinates and a 0.069 kcal/mol score difference at the same seed. The throughput panel is too small for a retrospective ABL1 enrichment claim.

The loopback driver-kill test passed on both hosts. One imatinib job completed from its original submission. The ligand with the injected bad atom type failed on both attempts and appeared as an exhausted ligand in the final ranking. Mac preparation also converted the curated public receptor PDB and the DUD-E single-conformer SDF files with Meeko.

```sh
uname -a
rustc -Vv
cargo -V
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked --workspace
cargo build --locked --workspace
ruff check apps/molecular-screening
ruff format --check apps/molecular-screening
python3 -m unittest discover -s apps/molecular-screening -v
python3 apps/molecular-screening/verify.py /tmp/abl1/redock \
  --mesh target/debug/mesh --vina /path/to/vina
```

The Rust checks and Python unit tests passed on both hosts. Linux Mint reported 173 Rust tests and one ignored benchmark. Ruff ran on macOS. Reproduce the public inputs using the pinned preparation requirements in the [application guide](../../apps/molecular-screening/README.md).

## Throughput

The LAN harness used default-profile Mesh binaries and the native Vina release binaries listed above. Each worker exposed two CPU slots and could run two simultaneous one-CPU jobs. The single-worker case used the Mac. The homogeneous case used two Linux daemons with disjoint logical CPU affinities on the same host. The mixed cases used the Mac and one Linux daemon. Receptor caches were warm on all three workers after redocking. Worker caches persisted across cases, and the harness rotated the case order between repetitions.

After preparing the panel and redock control using the application guide, run the benchmark from the source checkout. Build Mesh at the same source revision on both hosts. Use the Mac's reachable IPv4 address and pass each host's independently installed Vina path.

```sh
python apps/molecular-screening/lan.py /tmp/abl1/panel \
  --redock /tmp/abl1/redock --reference /tmp/abl1/reference.sdf \
  --mesh target/debug/mesh --vina "$MAC_VINA" \
  --remote "$LINUX_SSH_TARGET" --remote-repo "$LINUX_REPO" \
  --remote-mesh "$LINUX_MESH" --remote-vina "$LINUX_VINA" \
  --advertise "$MAC_LAN_IPV4" --slots 2 --repeats 3 --target-seconds 8 \
  --output /tmp/abl1-throughput --logs /tmp/abl1-controls
```

All 15 trials docked and collected results for all 16 ligands. Wall time includes artifact staging, native execution, collection, and driver polling. Controller payload bytes are application payloads sent during each trial. They include output artifacts consumed by the driver.

| Worker pool and policy | Wall times (s) | Ligands/s by trial | Median ligands/s | Median controller bytes sent |
| --- | --- | --- | ---: | ---: |
| Single Mac, static | 48.30, 48.10, 50.49 | 0.331, 0.333, 0.317 | 0.331 | 244,509 |
| Two co-located Linux workers, static | 64.06, 63.45, 64.02 | 0.250, 0.252, 0.250 | 0.250 | 226,920 |
| Mixed pool, static | 51.64, 52.43, 52.27 | 0.310, 0.305, 0.306 | 0.306 | 253,217 |
| Mixed pool, adaptive | 33.60, 35.26, 39.88 | 0.476, 0.454, 0.401 | 0.454 | 251,877 |
| Mixed pool, locality-aware | 38.98, 43.01, 44.02 | 0.410, 0.372, 0.363 | 0.372 | 229,214 |

Static sent eight ligands to each worker in the mixed pool. Adaptive scheduling assigned 11–12 ligands to the faster Mac and submitted 13–14 batches per trial. Locality-aware placement assigned 10–11 ligands to the Mac and submitted 15 batches per trial. Both adaptive policies grew from one to two ligands in observed batches. Mixed-pool median throughput was 48% above static for adaptive scheduling and 22% above static for locality-aware scheduling. The co-located Linux case measures two daemons on one host and shares that host's memory, cache hierarchy, and power budget.

Input hashes and seeds matched across trials. On each architecture, repeated executions produced identical per-ligand pose hashes and affinities. Across architectures, the largest panel affinity difference was 4.566 kcal/mol for `active-CHEMBL211508` at exhaustiveness 2. For screening decisions sensitive to these differences, use results from a single verified build and platform. The pilot compares dispatch and throughput under one fixed search protocol.
