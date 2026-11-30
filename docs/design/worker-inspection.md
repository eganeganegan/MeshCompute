# Worker inspection

Run `mesh-worker inspect` or `mesh-worker inspect --benchmark` to obtain one newline-terminated JSON object on stdout. Successful inspection exits with status 0. Invalid invocation exits with status 2 and prints usage to stderr. A runtime inspection failure exits with status 1 and prints a diagnostic to stderr.

| Field | Type | Meaning |
| --- | --- | --- |
| `schema_version` | Integer | Version of the record schema, initially `1`. |
| `os` | String | Rust executable target OS, such as `macos` or `linux`. |
| `arch` | String | Rust executable target architecture, such as `aarch64` or `x86_64`. |
| `cpu_parallelism` | Positive integer | Estimate from Rust's `available_parallelism` for the worker process. |
| `system_memory_bytes` | Positive integer or `null` | Total system memory visible to the OS probe, in bytes. The field is `null` when the reading is unavailable. |

Consumers should ignore added fields within a schema version. Resolve compatibility-sensitive changes through a new version. Derive executable platform labels from the Rust compilation target so a translated worker reports the architecture of its own executable.

On Linux, memory comes from the kernel's `MemTotal` field in `/proc/meminfo`. On macOS, it comes from `HW_MEMSIZE` via a read-only `sysctl`. In a container or VM, interpret memory as the total visible to that probe. Future scheduling will require explicit detection of job limits and reserved memory before admitting workloads. On other operating systems, the memory field is `null`.

The CPU figure is a usable parallelism estimate. The report separately includes CPU model, topology, instruction sets, available memory, storage, GPUs, executable names, network interfaces, power, and temperature where supported. See the [platform coverage table](hardware-resources.md#platform-coverage) for sources and limitations. Calibration is opt-in and adds a `calibration` object, with the network measurement unavailable in local inspection.

`inspect` additionally includes schema-v1 `telemetry` with provenance and unknown values. `mesh-worker telemetry --interval-ms 1000 --samples 10` emits flushed JSON lines; CPU utilization needs a second sample. See the [runtime telemetry contract](energy-thermal-scheduling.md#telemetry-contract).
