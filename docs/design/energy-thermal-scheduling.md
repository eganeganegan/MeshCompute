# Energy and thermal scheduling

Enable live energy/thermal placement with a validated JSON configuration:

```sh
mesh controller start --scheduling-config examples/energy/interactive.json
mesh worker start --controller http://127.0.0.1:50051 --benchmark
mesh-worker telemetry --interval-ms 1000 --samples 10
mesh nodes
```

Keep the usual role-token, TLS, artifact-store and database options. Configuration is read at controller startup; restart to change it. Without `--scheduling-config`, legacy FIFO/pull and artifact-locality placement remain unchanged. Workers still publish best-effort runtime telemetry. Existing task, reservation, lease, retry and cancellation semantics remain authoritative.

The example reserves two CPU slots, forbids GPU admission on battery/UPS, and pauses new assignments at serious OS thermal severity or 85°C on any reported sensor. It intentionally contains no invented wattages: balanced placement falls back to completion time until power inputs are explicitly configured. A worker with two or fewer slots cannot accept work under this example; choose an appropriate reserve for the worker. Unknown power source blocks GPU work under this policy, including desktops with no readable supply interface; set `unknown_telemetry: "allow"` only if that fallback is appropriate.

## Telemetry contract

`mesh-hardware::TelemetrySampler` exposes schema v1. The daemon samples at most once every two seconds on a blocking pool, then sends bounded additive `telemetry_json` in registration and heartbeat messages. Old workers/controllers may omit/ignore the field. `mesh nodes` exposes the latest record; `mesh-worker inspect` adds a first snapshot. CPU utilization needs a second sample. `mesh-worker telemetry` emits flushed newline-delimited JSON with explicit interval/sample limits.

Every reading has `value`, `kind` (`measured`, `estimated`, `unavailable`), `source`, `uncertainty`, and `note`. Null uncertainty means unquantified, not zero error. Hardware/driver values count as OS-reported measurements, without asserting laboratory accuracy. Estimates never become measurements through serialization. Missing, inaccessible, unsupported, reset or invalid counters remain unknown.

| Reading | macOS | Linux |
| --- | --- | --- |
| CPU utilization (%) | Public Mach host CPU counter deltas | `/proc/stat` deltas; idle includes iowait; guest excluded from total to prevent double counting |
| GPU utilization (%) | Unavailable through enabled public interfaces | DRM `gpu_busy_percent` on drivers providing it; listed devices only |
| CPU frequency (MHz) | Live Apple Silicon frequency unavailable through enabled public interfaces | CPUFreq `cpuinfo_cur_freq`; `scaling_cur_freq` fallback explicitly estimated |
| Thermal state / temperature | Foundation `NSProcessInfo.thermalState`; private SMC keys excluded | hwmon/thermal temperatures; no invented portable severity |
| Battery / source | IOPowerSources internal battery capacity, state and providing-source API | power_supply capacity, status and online supply; minimum charge of reported batteries |
| Power (watts) | Unavailable through enabled public interfaces | Readable hwmon `power*_average`/`power*_input` and battery `power_now`; separate sensor domains |
| Memory pressure (%) | Estimated Mach VM memory-occupancy proxy, explicitly labeled | Measured memory PSI `some avg10` stalled-time fraction |

Linux reports conflicting online-AC plus discharging-battery signals as an explicit conservative battery-source estimate. This protects against GPU admission during hybrid/battery-assisted operation without claiming certainty about the physical supply.

macOS memory occupancy is not an OS pressure severity and cannot be compared numerically with Linux PSI. NVIDIA/Intel devices lacking the implemented DRM utilization interface remain unavailable, even if another optional vendor tool could expose it. No runtime root access, shell telemetry commands, SMC, IOReport, powermetrics, SDKs, sysfs writes or governor changes are required. Discovery continues to probe hardware before advertising a backend.

Platform references: [Apple thermal state](https://developer.apple.com/documentation/foundation/processinfo/thermalstate-swift.enum), [Apple power/thermal guidance](https://developer.apple.com/documentation/xcode/responding-to-power-notifications), [Linux CPUFreq](https://docs.kernel.org/admin-guide/pm/cpufreq.html), [Linux hwmon units and domains](https://docs.kernel.org/hwmon/sysfs-interface.html), [power_supply](https://docs.kernel.org/power/power_supply_class.html), [AMDGPU utilization](https://docs.kernel.org/gpu/amdgpu/thermal.html), [PSI](https://docs.kernel.org/accounting/psi.html).

## Objectives and power inputs

`mode` is one of `completion-time`, `energy`, `balanced`, `battery-preservation`, or `thermal-avoidance`.

- Completion time minimizes predicted sustained execution plus input transfer time.
- Energy minimizes predicted joules over that same window.
- Balanced uses `(1-weight) × time/fastest_time + weight × energy/lowest_energy`, with `balanced_energy_weight` in `[0,1]` (default 0.5).
- Battery preservation adds no-GPU-without-AC and a 20% minimum-charge policy, and penalizes battery/UPS/unknown-source scores by 4×.
- Thermal avoidance defaults to serious severity / 85°C pauses, and penalizes warmer eligible workers.

An enabled `prefer_efficient_for_long_tasks_ms` changes completion-time ranking to energy ranking for the candidate set when a prediction crosses the threshold. Hard resource protections apply in every mode.

`resources` supplies the default `ResourcePolicy`; `workers` maps exact stable worker IDs from `mesh nodes` to whole-policy overrides. Overrides are replacements, not partial merges. Unspecified fields use `ResourcePolicy` defaults. Supply a measured power domain using `power_sensor` equal to an exact telemetry `power_watts.value[].id`, or an explicit positive `estimated_active_watts` model. These are optional. A valid fresh sensor takes precedence over the configured model. Sensor IDs may change across reboot/driver reconfiguration; verify them before reuse.

`estimated_active_watts` is a user model, never a measured value. Choose it from relevant sustained workload measurements and record its provenance separately. Do not substitute a chip's TDP for system power without acknowledging it as an unvalidated estimate. Cross-worker sensors must cover comparable domains: CPU package, GPU, battery and wall power are different quantities. Sensors are never summed automatically. Temperature policy uses the maximum listed sensor; it is deliberately conservative and is not a CPU-specific thermal attribution.

Prediction is `joules = watts × (sustained_execution_ms + input_transfer_ms) / 1000`. It includes estimated host/domain background consumption and cannot attribute concurrent work to one task. It excludes output publication, cluster idle energy, networking equipment and peripherals outside the sensor domain. Every joule prediction is an estimate, even when the watt input is measured. Total prediction uncertainty remains unquantified. Unknown-power workers rank after known-power workers for energy-dependent objectives; when all inputs are missing, completion time is the explicit fallback. The public `EnergyDecision` and live job `reason` JSON record the prediction, source, batch limit and explanation.

## Admission and adaptation

`reserve_cpu_slots` subtracts slots from schedulable capacity while charging existing reservations normally. It is cooperative admission, not CPU affinity or guaranteed interactive latency; use delegated Linux cgroups separately if enforcement is needed.

Thermal and minimum-battery thresholds immediately stop new assignment. Cooling must pass the configured temperature margin (5°C default), or severity must drop below the threshold, before resumption. Battery resumption requires charge above the threshold plus the margin (5 percentage points), or AC power. Resumption also waits `minimum_decision_interval_ms` (10 seconds default). Either supported severity or supported temperature can enforce a cross-platform thermal policy. If neither is available, the enabled protection follows `unknown_telemetry` (`pause` default, `allow` opt-in). An unknown optional frequency/utilization/power sensor alone never blocks an otherwise unprotected task. Stale/invalid telemetry counts as unknown. Freshness uses worker wall-clock timestamps, a 15-second age default, and 5-second future-skew tolerance; synchronize cluster clocks.

The controller passes only currently compatible, available workers into `EnergyScheduler`; platform, backend, memory, GPU selectors, artifact cache capacity, checkpoint support, labels and exclusive resources stay hard constraints. Configured placement supersedes the old artifact-only speed preference, while retaining transfer cost. Legacy workers without telemetry can still run unprotected tasks; protected tasks follow the unknown-data policy.

Successful accepted reports update bounded exact-command history after the database commit. Duplicate reports do not train twice, and failures/partial attempts do not train. The live class hashes command, input digests, requested allocation, platform and output declarations. The public API requires callers to include workload shape, hardware and backend identity in their class. Re-registration clears a worker's model, and controller restart starts cold. There is no performance-model migration or persistence claim.

A sustained prediction uses recent execution EWMA plus EWMA absolute deviation, both with weight 0.25. The first four observations establish a cold baseline; after six observations, a recent mean above 120% of baseline flags degradation. This detects slowdown, not its cause: contention and thermal throttling require independent telemetry evidence. Before history exists, live prediction uses worker floating-point calibration against a fixed one-second baseline, or that uncalibrated baseline. Exact native commands do not provide semantic work units, so cross-command extrapolation is intentionally absent.

The target assignment group size is `clamp(target_batch_duration_ms / sustained_duration_ms, 1, maximum_batch_size)`, halved for observed degradation or fair/higher thermal severity. Changes wait the minimum interval and a 20% size difference. The live controller uses this as a per-worker active-assignment limit in addition to declared concurrency/resources; the public API returns it to batch-capable callers. It never rewrites native command arguments, splits an arbitrary kernel, or preempts work. Placement switches require the minimum interval and `switch_improvement_percent` (10% default), unless the previous worker is no longer eligible.

History, placement and batch state each retain at most `maximum_history_keys` (4096 default). History evicts the least recently observed key, with stable tie breaks. Full protection-state capacity conservatively refuses an additional worker instead of discarding cooldown state. Policy scans are linear in eligible workers; bounded-state eviction scans occur only at capacity. OS reads, database transactions and process operations remain outside asynchronous RPC executors. Decisions influence future work only. The existing explicit `--drain-battery-percent` option retains its documented stop-after-grace behavior; enabling this scheduler adds no telemetry-driven interruption.

See [research evaluation](../benchmarks/energy-thermal.md) and [ADR 0011](../adr/0011-energy-thermal-scheduling.md).
