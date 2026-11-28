# Hardware discovery and reservations

Run `mesh-worker inspect` for the local inventory or `mesh nodes` for the inventory, reservation capacity, and optional calibration last registered by each worker. Missing readings are `null`. Empty arrays mean that a probe completed without finding entries. Measurements are snapshots, with the available memory sampled when the worker starts. Restart the worker after changing devices, command availability, or resource settings.

## Platform coverage

| Signal | macOS ARM64 | Linux x86-64 and ARM64 |
| --- | --- | --- |
| CPU and topology | Executable platform, sysctl model and core counts, ARM runtime feature detection, and named performance levels | Executable platform, procfs model or ARM part IDs, common ISA flags, online CPU and sibling topology from sysfs, and performance classes when the kernel exposes CPU capacities |
| Memory | Physical bytes and a Mach VM estimate of free plus inactive pages | `MemTotal` and `MemAvailable` from procfs, with readable cgroup v2 ancestor limits and headroom applied to effective capacity |
| Storage | Capacity and available bytes of the filesystem containing the worker's working directory | Same |
| GPU and accelerator memory | Metal device names, registry IDs, supported Apple families, unified-memory flag, and recommended working-set budget. IOKit provides hardware-only inventory when the Metal runtime cannot open the device | CUDA and HIP devices visible through loadable driver libraries, runtime-reported compute capability and memory when exposed, and DRM inventory for devices without a verified compute backend |
| Interfaces and executables | IPv4 and IPv6 addresses and interface flags. Executable files are resolved via the worker's `PATH` | Same |
| Power and thermal | IOKit power source and internal battery charge. Foundation reports thermal pressure state. Public APIs used here provide no per-sensor temperatures | Power supply and battery attributes from sysfs. Temperatures come from hwmon or thermal zones |
| OS enforcement | Reservation only | Optional CPU bandwidth and memory limits using a delegated cgroup v2 subtree |

The CPU reservation pool defaults to Rust's estimate of available parallelism, which can differ from machine-wide or online logical counts. Linux physical-core counts fall back to procfs when sibling IDs are missing. Linux's heterogeneous classes reflect scheduler-capacity tiers and may be unavailable on hybrid CPUs. ARM procfs identifiers are reported as identifiers when a model name is unavailable.

GPU discovery reports a device independently from its suitability for placement. A DRM display function alone does not establish CUDA or HIP readiness. Linux uses `libcuda.so.1` and the installed `libamdhip64` runtime when present. CUDA and HIP placements are disabled for a backend when runtime visibility overrides could invalidate its device ordinals. Normal native commands inherit these visibility restrictions. Metal reports a recommended working-set budget separately from dedicated device memory. Unknown or integrated GPU memory sharing is accounted conservatively against the host reservation pool. CUDA/HIP driver calls, macOS permissions, and kernel or container visibility can all limit inventory.

The built-in executable list covers tools such as GROMACS, CHARMM, LAMMPS, NAMD, ORCA, Quantum ESPRESSO, Vina, Julia, and Python. `gmx` or `gmx_mpi` also satisfies the `gromacs` requirement. Detection checks executable presence and permissions. A requirement does not choose or replace the executable in the command vector.

## Configure a worker and submit work

```sh
mesh worker start --cpu-slots 8 --memory-limit 16G --max-concurrency 4 \
  --labels office,fast-storage --exclusive microscope --probe-executables my-solver
mesh submit --cpus 4 --mem 8G -- gmx mdrun -nt 4
mesh submit --gpu 1 --backend metal --gpu-mem 2G -- ./metal-solver
mesh submit --arch arm64 -- ./simulate
mesh submit --requires gromacs --labels office -- gmx --version
mesh submit --exclusive microscope -- ./capture
```

These examples assume the requested programs and devices are installed and the worker exposes the stated capacity. Size suffixes use powers of 1024. `--arch arm64` accepts workers reporting `aarch64`. An arch-only or OS-only constraint leaves the other dimension open. A submission with neither option still targets the CLI's own OS and architecture by default. `--any-platform` opens both dimensions.

A worker defaults to one concurrent job, its detected CPU slots, and its initial available-memory reading. `--memory-limit` sets a fixed reservation budget up to the detected effective memory limit. An unknown budget does not admit positive memory requests. A job defaults to one CPU slot and no explicit memory reservation. Request memory for workloads that need admission accounting or OS memory enforcement. Worker labels and exclusive resources are comma-separated identifiers. Labels filter eligible workers. Exclusive resources and assigned GPUs can each be held by only one assignment on a worker. The scheduler accounts resources per worker. Run one daemon per machine or partition resources explicitly across co-located daemons. `--gpu-devices` accepts comma-separated inventory IDs or `none`. `--gpu-memory-limit` can lower the reported reservation budget on each enabled GPU.

The controller assigns the oldest job that fits available resources. Active reservations remain charged until a result is accepted or the lease expires. A persisted reservation remains visible with the job after release. GPU memory is requested per device, and one job's GPUs come from the same backend. A task that cannot fit any eligible worker stays queued.

Jobs receive `MESH_CPU_SLOTS` and, when requested, `MESH_MEMORY_BYTES`. GPU jobs receive `MESH_GPU_BACKEND`, `MESH_GPU_IDS`, `MESH_GPU_SELECTORS`, and optionally `MESH_GPU_MEMORY_BYTES`. CUDA and HIP jobs also receive their runtime visibility variable. Metal applications must select the assigned registry IDs themselves. Accelerator visibility variables and memory reservations are cooperative. They do not provide GPU isolation or hard VRAM quotas.

## Linux enforcement

An administrator must delegate a writable cgroup v2 subtree with `cpu` and `memory` enabled in `cgroup.subtree_control`, plus permission to move the worker's children into its descendant cgroups. Start the worker with `--cgroup-root /path/to/delegated/subtree`. The worker verifies the cgroup filesystem and probes child creation and control-file access. The kernel must expose `cgroup.kill`. A task that cannot enter its group fails before its executable starts.

Each assignment gets a child cgroup. The worker applies `cpu.max` as a CPU-time quota and applies `memory.max` when the task requests memory. CPU slots do not pin cores. The worker uses cgroup termination and cleanup in addition to Unix process-group cleanup. These limits are local controls for trusted jobs. They are neither a security sandbox nor a guarantee against workloads or users that can change the delegated controls.

On macOS, or when a Linux worker starts without `--cgroup-root`, MeshCompute accounts reservations in the controller and provides resource hints to jobs. The operating system can still run processes outside the reserved CPU, memory, or accelerator amounts.

## Calibration

Calibration is disabled by default. Set `--benchmark` on the worker to sample integer and floating-point loops, memory-copy throughput, temporary-file write plus sync throughput, and bidirectional gRPC echo throughput to the controller. `--no-benchmark` explicitly selects the default. Use `mesh-worker inspect --benchmark` for local measurements without the network probe. Results are persisted beside hardware capabilities. Failed storage or network samples are `null`.

These measurements describe bounded operations under current conditions. They depend on compiler optimization, cache, filesystem, power state, and controller path. They are useful for comparing repeat runs under comparable conditions. Calibration does not affect placement yet.

## Validation

```sh
cargo test --locked --workspace
cargo run --locked -p mesh-worker -- inspect
cargo run --locked --release -p mesh-worker -- inspect --benchmark
```

The suite covers mocked capabilities, actual local discovery, concurrent reservations, and SQLite migration and restart. Running the multi-process tests requires permission to bind TCP on loopback. Validate driver probes on hosts with the corresponding hardware. On Linux, set `MESH_TEST_CGROUP_ROOT` to a delegated subtree and run `cargo test --locked -p mesh enters_and_limits_a_delegated_cgroup` to exercise real kernel enforcement.

## Platform references

- [Apple Metal device memory architecture](https://developer.apple.com/documentation/metal/mtldevice/hasunifiedmemory)
- [NVIDIA CUDA Driver API device management](https://docs.nvidia.com/cuda/cuda-driver-api/cuda_driver_api/group__CUDA__DEVICE.html)
- [AMD HIP runtime API](https://rocm.docs.amd.com/projects/HIP/en/latest/doxygen/html/hip__runtime__api_8h.html)
- [Linux cgroup v2](https://docs.kernel.org/admin-guide/cgroup-v2.html)
