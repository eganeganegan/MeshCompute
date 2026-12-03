# GROMACS ensemble verification and pilot

Measured December 3, 2026, at application revision `5a089be39e4bd7fed07cbfef5749c83ef277490a`. The operator, controller, and one worker ran on an Apple M4 (arm64, 10 logical CPUs) with macOS 27.0.1 and Darwin 27.0.0. The second worker ran on an AMD Ryzen 7 8845HS (x86-64, 16 logical CPUs) with Linux Mint 22.3 and kernel `7.0.0-43-generic`. The mixed pool used mutually authenticated TLS over the LAN. macOS Rust was 1.98.0 (88d9e12ae, LLVM 22.1.8), Cargo 1.98.0 (797e8a9bc), and Python 3.11.9. Linux Rust was 1.100.1 (20ddd0171, LLVM 23.1.5), Cargo 1.100.1 (3acc79c0c), and Python 3.12.3. Mesh binaries used the default Cargo profile.

## Scientific setup

The system contains 1,048 atoms, including capped alanine dipeptide and TIP3P water. It uses AMBER99SB-ILDN, a 2 fs timestep, PME electrostatics, velocities generated per replica, and a 300 K velocity-rescaling thermostat for the pilot. Both hosts prepared the same system manifest. The pilot used one CPU slot per simulation and analyzed phi and psi on a periodic grid with 30° bins. Every 10 ps trajectory contributed frames every 0.1 ps after the first 1 ps. Four replicas per epoch for three epochs gave 0.120 simulated ns per trial for both fixed and adaptive allocation. Adaptive children started from observed coordinates with new velocity seeds. [Pinned public system](https://github.com/gromacs/copernicus/tree/e5418d32f951a0ae7ef5cd96e47f0bbbfef84000/examples/msm/alanine-dipeptide-msm)

| Provenance item | SHA-256 |
| --- | --- |
| Prepared native system manifest | `cd119d90284f48f83167786e4cc09a0a1d498df5c7b13c23115a5a6df7213b46` |
| Prepared alchemical system manifest | `a1421826696d6f01521db2199a0e6076861a9fca3cd24654e2d8bd19e104df96` |
| GROMACS 2026.4 Homebrew executable | `2339cb06edcd9d136222867dad4695f9af65617412bd85ccc4afb3b018f4aadc` |
| macOS libgromacs | `fa1c5b8910a81fff734dcea1ed306433cfe5b05451ea59931157ac9d3e727cb2` |
| GROMACS 2026.4 Linux executable | `7d53d25b4d68492ea3d6e36ed2c059a6231ab5352b0c49c494186b1655718151` |
| Linux libgromacs | `af8360f3cd927e6ef271e4769f7654732c05f7a28047bbe52a98f1a714b600c5` |

## Validation

The loopback checks compared a split Mesh trajectory to an independent single-invocation GROMACS run for the same input and seed. Phi and psi values were compared to native GROMACS dihedral analysis. Each reference yielded 11 frames. Linux used the same force field and native feature reference as macOS.

| Platform | Final coordinate RMSD (nm) | Largest periodic feature error (°) | Replacement assignment (s) | Interrupted run collected (s) |
| --- | ---: | ---: | ---: | ---: |
| macOS arm64 | 0.0005762 | 0.0004710 | 1.184 | 19.410 |
| Linux x86-64 | 0.0005628 | 0.0004257 | 1.766 | 19.127 |

Each interruption occurred after a real checkpoint publication. The replacement worker resumed at integration step 7,500, completed step 30,000, and returned all 601 expected coordinate frames. The restored checkpoint digest matched the published digest on both hosts. Assignment time is elapsed time from beginning worker termination until the controller reported the replacement attempt. [GROMACS simulation continuation](https://manual.gromacs.org/2026.4/user-guide/managing-simulations.html)

```sh
uname -a
rustc -Vv
cargo -V
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked --workspace
cargo build --locked --workspace
python3 -m unittest discover -s apps/md-ensemble -v
python3 apps/md-ensemble/lab.py reference /tmp/md-fixture --mesh target/debug/mesh --output /tmp/md-reference
python3 apps/md-ensemble/lab.py recovery /tmp/md-fixture --mesh target/debug/mesh --output /tmp/md-recovery
```

The locked Rust workspace checks, four Python unit tests, and real GROMACS reference and recovery runs passed on both hosts. Ruff passed on macOS. Linux Mint reported 173 workspace tests passed and one ignored benchmark. Linux reused an isolated Cargo target with two build jobs and disabled incremental and debug symbols.

## Mixed-platform pilot

```sh
python3 apps/md-ensemble/lab.py pilot /tmp/md-fixture \
  --mesh target/debug/mesh --output /tmp/md-lan \
  --remote "$LINUX_SSH_TARGET" --remote-repo "$LINUX_REPO" \
  --remote-mesh "$LINUX_MESH" --remote-gmx-dir "$LINUX_GROMACS_BIN" \
  --advertise "$MAC_LAN_IPV4" --repeats 2
```

The harness ran two repetitions with rotated case order. Each worker exposed two CPU slots. Every case committed 12 complete trajectories per trial. Both workers each executed six trajectories in every mixed-pool trial. Twenty of the 79 simulation and analysis pairs in the full LAN check used different workers. The total includes the six pilot runs, four temperature-sweep replicas, and three lambda windows.

| Pool and allocation | End-to-end wall time (s), trials 1 and 2 | Median aggregate ns/day | Observed bins of 144 | Bins per simulated ns |
| --- | --- | ---: | ---: | ---: |
| Single Mac, fixed | 50.74, 48.32 | 209.5 | 41 | 341.7 |
| Mac and Linux, fixed | 29.41, 27.86 | 362.3 | 42 | 350.0 |
| Mac and Linux, adaptive | 27.57, 26.59 | 383.0 | 43 | 358.3 |

These are end-to-end rates with checkpoint publication, artifact transfers, and analysis. Effective committed simulation slot utilization was 38.2–40.0% on the single Mac. On the mixed pool it was 32.8–34.4% on macOS and 33.5–35.9% on Linux for fixed allocation, and 35.0–36.0% and 36.2–37.3% for adaptive allocation. The fraction divides accepted simulation attempt slot time by advertised slots times case wall time. It excludes analysis and uncommitted attempts and measures allocation occupancy, independent of OS CPU accounting.

Each throughput run contributed 1,092 post-burn-in frames. The fixed runs contained twelve independent seeds and the adaptive runs contained four independent ancestral roots whose descendants share starts. The application reports root-bootstrap intervals for exploratory visitation. The mixed fixed epoch-to-epoch Jensen–Shannon divergences were 0.300 and 0.078 bits. The corresponding adaptive divergences were 0.155 and 0.109 bits. None of the six trials reached the configured criterion of two successive comparisons at or below 0.1 bits. Coverage and throughput results apply to this short pilot.

The temperature check completed two replicas at 295 K and two at 310 K. Every lambda window at 0, 0.5, and 1 produced eleven finite native DHDL records. A direct unsplit macOS GROMACS run at lambda 0.5 reproduced both derivative extrema of the distributed window, −149.82976 and 1303.9511 kJ/mol. The lambda 1 smoke window produced a large derivative of about 70.4 million kJ/mol. These short, shared-start window runs validate execution and series collection. Equilibrated starts and overlapping energy distributions are prerequisites for a defensible free-energy estimate. [GROMACS free-energy output options](https://manual.gromacs.org/2025.4/user-guide/mdp-options.html)

Energy efficiency was unmeasured. macOS ran on battery at 98–100% and reported system watts unavailable in unprivileged Mesh telemetry. Linux ran on AC and its RAPL energy files denied unprivileged reads. Neither host exposed an attributable energy reading for these runs.
