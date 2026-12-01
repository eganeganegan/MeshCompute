# Physical language-interface validation

Measured December 1, 2026. Both release benchmark datasets and the physical TLS
interoperability run use clean source revision
`6f7a3255884bc9afb64f9b91b982d3e1f711d396`. The subsequent fixture-only revision
`a970894f15460d6269635fd350c1b81407ec94a3` also passed Mint's full workspace checks
and the complete language suite pinned to one CPU. It changes the integration
fixture's requested slots, not the measured binding or numerical code.

## Environments and commands

| Host | Environment |
| --- | --- |
| macOS ARM64 | Apple M4, 24 GiB RAM, macOS 27.0.1 / Darwin kernel 27.0.0, AC/default power mode, Rust/Cargo 1.98.0, Apple Clang 21.0.0, Python 3.11.9, Julia 1.10.14 and 1.13.1 |
| Authoritative Mint x86-64 | Ryzen 7 8845HS, Linux Mint 22.3 / kernel 7.0.0-43-generic, MemTotal 14,058,452 KiB, AC online=1, performance governor read from sysfs, Rust/Cargo 1.100.1, GCC 13.3.0, Python 3.12.3, Julia 1.10.14 |

Both used maturin 1.16.0, PyO3 0.24.2/abi3-py310, NumPy 2.1.3, ruff 0.14.3,
JSON3 1.14.4 and the committed Cargo/Julia manifests. The test venvs were isolated;
Julia was installed from official SHA-256-verified binaries. Download metadata is
in [julia-install.json.gz](results/julia-install.json.gz). No deliberate competing
workload ran during each host's benchmark; remote verification ran while the Mac
was measured. Background OS work and thermal conditions were not controlled.

Run the exact [release build and benchmark commands](README.md). Raw JSON records
retain every batch, source revision, command, OS, CPU, compiler/interpreter
versions, power label and native library SHA-256:
[Mac](results/macos-arm64.json.gz), [Mint](results/mint-x86_64.json.gz).
Rust/C++/Python/Julia use the default Cargo release profile; C++ additionally uses
`-O3`. Mac wheels were built with `MACOSX_DEPLOYMENT_TARGET=12.0`. Build and import
costs are outside timed sections. These are local sequential API calls, not
network, scheduler, distributed-array or GPU performance measurements.

## Gross boundary latency

Values are **microseconds per call**, the median of seven batch means. This is
not a per-call p50. Each echo case has 32 warmups and 128 calls per batch, or 64
at 1 MiB. All seven means are retained in the raw data.

| Host / call path | Empty | 1 KiB | 64 KiB | 1 MiB |
| --- | ---: | ---: | ---: | ---: |
| macOS / rust-direct | 6.81 | 6.91 | 12.66 | 42.77 |
| macOS / cpp-raii | 9.39 | 9.28 | 12.61 | 44.10 |
| macOS / python-pyo3 | 16.09 | 15.97 | 19.46 | 67.38 |
| macOS / julia-cabi | 7,497.35 | 7,489.96 | 7,511.64 | 7,991.21 |
| macOS / python-pyo3-async | 6,259.87 | 6,287.44 | 6,312.96 | 6,666.99 |
| Mint / rust-direct | 14.14 | 15.86 | 23.12 | 737.79 |
| Mint / cpp-raii | 11.76 | 13.57 | 22.16 | 58.72 |
| Mint / python-pyo3 | 25.53 | 25.10 | 34.02 | 1,131.01 |
| Mint / julia-cabi | 6,991.30 | 7,011.94 | 7,039.25 | 7,559.69 |
| Mint / python-pyo3-async | 6,065.95 | 6,064.67 | 6,103.11 | 7,287.98 |

Python synchronous and C++ calls remain much cheaper than the cooperative
Python async and Julia waits for these small local operations. The latter poll
at 5 ms and incur host timer/scheduling costs: an empty call costs about
6–7.5 ms here. Applications should batch useful work rather than dispatch tiny
local operations one at a time through those waits. This result is exposed,
not subtracted from the reported latency.

The independent processes have different allocation lifetimes and polling paths;
these measurements do not isolate a constant FFI tax. In particular Mint's C++
1 MiB path was faster than the direct Rust reference, and Mint's Python 1 MiB
path was much slower than the Mac's. Allocator and scheduler effects may
contribute, but were not profiled. Do not infer a language ranking or subtract
Rust's time from another row to estimate pure binding overhead. Single-host,
single-trial measurements do not establish a general performance envelope.

The raw allocation-free version getter cases exclude request creation, JSON and
copies. Rust's reference is a black-boxed constant; C++ calls the exported getter,
Python calls the PyO3 getter and Julia uses ccall. Those reference rows are not
comparable to an RPC and do not predict task throughput.

An earlier clean revision `fdc98146b3e5ba9647f3b5ee9ba5fa5faf673bb4` extracted
Python bytes as a generic sequence. Its Mac synchronous 1 MiB call measured
6,576.07 us, versus 67.38 us after contiguous-byte extraction. The
[before dataset](results/macos-before-bytes-copy.json.gz) is retained. This
motivated the copy-path change; it is one fixture comparison, not a claim about
end-to-end distributed application speedup. All paths still copy owned buffers.

## Correctness, failure and installation checks

Both physical hosts passed:

```sh
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked --workspace
cargo build --locked --workspace
cargo clippy --locked -p mesh-python --features python --all-targets -- -D warnings
ruff check bindings
ruff format --check bindings
python bindings/tests/run.py --skip-build --python /absolute/venv/bin/python --julia /absolute/path/to/julia
python bindings/tests/install_native.py
```

Use `PYO3_PYTHON` for the selected interpreter and `CARGO_INCREMENTAL=0` to
reproduce these builds. The installed Python wheel, Julia package and strict
C11/C++17 programs exercised authenticated discovery, task execution, idempotent
replays and conflicting keys, task failure/cancellation, artifacts, explicit
approved maps and rejected manifests/functions, async event-loop progress,
workflow dependencies/recovery/cancellation and portable JSON integer bounds.
Four real rank pairs (C/Python, C++/C, C++/Julia, Python/Julia) exchanged tagged
f64 messages and transposed/gathered a distributed matrix. Unit tests covered
ABI layouts, null pointers and invalid slots, retained/released ownership, malformed
requests and group-wide cancellation/failure. The close regression tears down
16 pairs of independent native runtimes immediately after collective close.

The one-CPU Mint run used `taskset -c 0` around the complete language harness;
both workers requested one slot. It passed all eight Python cases, fourteen
Julia assertions, native clients and four mixed-language rank pairs. This
covers constrained runners without inventing extra CPU capacity. Mac additionally
passed the complete language suite with Julia 1.13.1. Rust 1.85 binding/collective
tests and the optional Python-feature check passed locally. CI also checks the
full minimum-Rust workspace and installed packages on Ubuntu ARM64/x86-64 and
macOS with Python 3.10 and Julia 1.10 LTS.

Default builds explicitly reject Metal residency. The feature-enabled C ABI
passed a real private Metal buffer round trip on the M4 (`cargo test --locked
-p mesh-ffi --features metal`). This is CPU computation with copied staging;
no GPU kernel/network zero-copy performance is claimed. CUDA/HIP device views,
Windows, 32-bit and big-endian Julia hosts remain unsupported. No Python Metal
wheel performance or accelerator SDK installation matrix was measured.

Wheel/source archives were audited to exclude local AGENTS/ROADMAP files and
build caches. The source archive was independently rebuilt with
`pip wheel --no-deps --no-build-isolation` using the installed pinned build tools,
and CMake installation/find_package compiled both documented native examples.
The rebuilt Mac source wheel SHA-256 was
`ec6c7cac17bb49afffc2847a4f8676a569fc4dfef91f72c5093761d2067a3aa8`.

Logs: [Mac workspace/MSRV](results/macos-workspace.log.gz),
[Mint workspace/languages/install](results/mint-verification.log.gz),
[Mint one-CPU run](results/mint-one-cpu.log.gz),
[Mac languages](results/macos-cross-language.log.gz),
[Julia 1.13](results/macos-julia13.log.gz),
[physical Metal](results/macos-metal.log.gz),
[source package build](results/source-package-build.log.gz).
Rust 1.100's Cargo also reports an unused manifest dependency for the default
SDK-free Python stub; compiler/Clippy checks passed with warnings denied.

## Mixed-architecture LAN

The [LAN harness](../../../bindings/tests/lan.py) launched an installed Python
ARM64 rank on the M4 and a C++ x86-64 rank on Mint at the same committed revision.
It generated temporary mutually authenticated TLS credentials, verified a tagged
f64 value, then created local rows of a 2x2 matrix, transposed and gathered them
on both hosts, and closed both ranks successfully. Private credentials were
removed. The [raw record](results/tls-arm64-x86_64.json.gz) includes commands,
architectures, endpoint manifest and both successful rank outputs, without tokens
or private keys. This verifies interoperability, not LAN latency/bandwidth.
