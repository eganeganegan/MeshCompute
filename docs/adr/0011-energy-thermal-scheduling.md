# 0011. Unprivileged telemetry and conservative energy/thermal placement

**Status** Accepted

## Context

Consumer workers range from passive Apple Silicon laptops to actively cooled Linux systems. Peak calibration cannot predict sustained performance under heat, battery constraints or interactive contention. Portable unprivileged interfaces expose different sensor subsets. Rated power, battery percentage and undocumented device counters cannot support truthful cross-platform task-energy claims.

## Decision

Keep collection in `mesh-hardware`, policy in `mesh-scheduler`, and assignment/leases in the controller. Add a versioned telemetry record with provenance, measurement/estimate/unavailable kind, units and explicit uncertainty. Share those types with policy through the existing hardware crate. Platform collection remains behind target configuration and uses public Mach/Foundation/IOPowerSources or readable Linux procfs/sysfs; no privileged or private telemetry path is required. Additive bounded Protobuf JSON fields preserve absent-field compatibility.

Opt in to live scheduling through a validated controller configuration. Default legacy placement stays unchanged. Configured policies operate only on compatible, available candidates and support completion time, predicted energy, balanced, battery preservation and thermal avoidance. Power inputs require an explicitly selected sensor domain or an explicit user estimate. Unknown energy stays unknown; all-missing energy falls back to completion time. Hard battery/thermal policies default to pausing on unknown relevant data. Either available thermal severity or temperatures can enforce the cross-platform threshold; clock-synchronized freshness is explicit.

Use bounded exact-workload EWMA/deviation history from successful, idempotently accepted results to estimate sustained performance, flag degradation and adapt independent-assignment batch limits. Keep placement and batch changes behind minimum intervals and hysteresis. Clear models on re-registration and controller restart. Do not transform arbitrary native commands or interrupt leased workloads when telemetry changes.

Provide both controlled physical collection/integration tools and a deterministic fixed-trace evaluator against performance-only placement. Synthetic scenarios cannot claim physical energy. Domain coverage, source revision, instrument gaps and unquantified error are part of reporting. Fixed counterfactual thermal traces cannot establish causal policy savings.

## Alternatives

Privileged powermetrics/SMC/IOReport or root-only power interfaces were rejected for normal runtime. A universal watts estimate from TDP was rejected because domain and workload differences would hide missing instrumentation. Automatically summing sensors would double-count overlapping domains. Telemetry-driven arbitrary process interruption was rejected because workloads may have external effects or no checkpoint support. Persisting unbounded native-command histories would enlarge controller state before controlled evidence justifies it.

## Consequences

Default builds need no new accelerator SDK or dependency resolution beyond the existing hardware crate. macOS exposes useful thermal/battery signals while live frequency, GPU utilization and watts remain explicitly unavailable through enabled interfaces. Linux support depends on readable driver files and reports partial device coverage. Missing power instrumentation limits energy claims rather than producing fabricated measurements. Exact-command history adapts conservatively but learns slowly across unique inputs. Cold controller restarts lose learned performance/cooldown state; current telemetry still enforces admission. Sensor-domain configuration, synchronized clocks, representative workloads and separate hardware experiments remain operator responsibilities.

See the [design](../design/energy-thermal-scheduling.md) and [research protocol](../benchmarks/energy-thermal.md).
