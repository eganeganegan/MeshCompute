# Energy, thermal and responsiveness evaluation

Use two complementary experiments: controlled hardware trials for physical effects, and deterministic trace replay for scheduler behavior. Keep synthetic predictions, derived sensor integrals and calibrated measurements separate. There are no physical energy-savings claims in this change.

## Hardware experiment

Build once, outside measurement. Use the same source revision, lockfile, optimization level and workload parameters on the passive Apple Silicon laptop and actively cooled Linux machine. Verify the actual cooling configuration manually. Record ambient temperature, fan/power profile, lid state, AC/battery, battery charge, display/peripheral load, CPU reservation/concurrency, cache state and numerical correctness. Avoid firmware/governor changes during a trial. Keep background activity consistent, and save idle power separately if instrumentation allows it.

```sh
cargo build --locked --release -p mesh-worker -p mesh
./target/release/mesh-worker telemetry --interval-ms 250 --samples 20 \
  > /tmp/mesh-telemetry-capabilities.jsonl
python3 docs/benchmarks/energy_thermal.py \
  --worker ./target/release/mesh-worker --tasks 300 --interval-ms 250 \
  --cooldown-secs 120 --trial-label cold-to-sustained --output /tmp/mesh-thermal-trial.json \
  -- python3 -c 'sum(i*i for i in range(4000000))'
```

The reference command is a CPU correctness/harness workload; substitute a versioned representative workload for research. Choose enough repeated work to reach a thermal steady state (at least 10–20 minutes on passive hardware), then repeat at multiple declared CPU allocations and GPU loads. The harness never interrupts a command in response to thermal or battery telemetry. Monitor the machine as usual and use normal task cancellation if desired.

The JSON retains inventory, compiler, OS, base revision, a source-file fingerprint, command, label, timestamped raw readings and per-task results. The first four successful tasks form the cold-start summary; the last half form the sustained summary. Keep all durations, failures and raw data rather than reporting only a selected median. A slowdown is a degradation observation, not proof of thermal causality. Relate duration trends to Foundation severity on macOS, and temperatures/frequency on Linux. Report unavailable frequency/GPU/watt data explicitly. Compare cooling/rest trials and matching sustained intervals to test a thermal explanation.

The harness also probes 20-ms thread wakeup lateness and reports p95 per-task and whole-trial values. This measures a responsiveness proxy and includes probe overhead. For user-facing responsiveness, run a fixed, externally timed interaction script (e.g. editor keystroke-to-render or foreground app frame latency) on the same worker; record p50/p95/p99 with and without competing work. Do not relabel timer lateness as application interaction latency.

For readable Linux watt sensors, choose an exact domain from the telemetry output and rerun with both options:

```sh
python3 docs/benchmarks/energy_thermal.py \
  --worker ./target/release/mesh-worker --tasks 300 --cooldown-secs 120 \
  --power-sensor /sys/class/hwmon/hwmon0/power1_average --power-scope cpu-package \
  --output /tmp/mesh-package-energy.json \
  -- python3 -c 'sum(i*i for i in range(4000000))'
```

That path is illustrative; use a sensor actually available on the machine. The harness integrates only measured power from that exact domain with trapezoids and interpolated bracketing endpoints. It never extrapolates, fills missing readings, sums overlapping sensors or converts a configured watt model into an energy measurement. Clock reversal, estimated readings, missing coverage or gaps above 2.5 sampling intervals make the task's energy unavailable. Instrument accuracy and sampling/integration error remain unquantified. The integral is labeled `derived-from-measured-power`, not a calibrated task-energy measurement. Background consumption and concurrent work are included in the domain. Short tasks below sensor cadence need longer controlled batches or a faster instrument.

For Apple Silicon without an available supported wattmeter, report joules and performance/watt as **unavailable**. An external, calibrated wall meter can measure a comparable whole-system domain on both hosts. Record meter model, accuracy, firmware, sample cadence, time synchronization, AC charger losses, battery charging/discharging behavior and start/end integration boundaries. A battery percentage change, rated TDP or modeled watts is not a measured joule value. Compare the same sensor domain across hosts; CPU package versus wall power is not a meaningful energy comparison.

Energy per task is total instrumented-domain joules divided by successfully completed tasks in the same window. Performance per watt is tasks/second divided by average domain watts over that window, equivalent to tasks/joule. Account for failures, pauses, idle windows and output publication explicitly in a whole-experiment result. The local harness's successful-task summaries exclude inter-task gaps and failed attempts; use raw continuous data for cluster-wide energy accounting.

## Compare live scheduling policies

Start an isolated controller and the same enrolled workers for each trial. Keep workload definitions, input/cache preparation, worker CPU slots, memory, concurrency and compatibility fixed. Use versioned JSON configs that differ only in `mode` when comparing objectives. For a reservation experiment, compare matched trials with `reserve_cpu_slots` changed, and label that factor separately. Specify power inputs from suitable instruments or transparently label configured estimates. Default unknown-data handling must be recorded because it may pause workers lacking power-source telemetry.

```sh
mesh controller start --db /tmp/mesh-energy.db --artifact-store /tmp/mesh-energy-artifacts \
  --scheduling-config /tmp/mesh-completion-time.json
# Start matching workers with --benchmark, then run the fixed submission workload.
mesh submit --array inputs/*.dat --array-concurrency 16 --array-queue 16 -- \
  ./versioned-workload '{input}'
mesh jobs > /tmp/mesh-policy-jobs.json
mesh nodes > /tmp/mesh-policy-workers.json
```

Use normal TLS and role credentials for a multi-host run. Paginate `mesh jobs` if the trial exceeds the page size. Retain per-job `reason` JSON decisions, actual attempt durations/results, per-worker telemetry streams and all instrument logs. The local benchmark harness does not enable a policy simply through its `--trial-label`; placement comparisons require running the configured controller. Reinitialize controller/worker state and caches according to the recorded trial protocol, rather than reusing learned history from one policy in another. Do not delete or overwrite an unrelated checkout, cache or database.

Compare `completion-time` (performance-only), `energy`, `balanced`, `battery-preservation`, and `thermal-avoidance`. Randomize policy order with a recorded seed, perform at least five repetitions, and cool to a recorded baseline before cold trials. Add sustained trials without cooldown between tasks. Test AC and battery separately where hardware permits; do not attribute AC charging energy to task computation. Include a controlled foreground workload to test responsiveness and a safe temperature/telemetry trace around thresholds to test stability.

Report total completion time/makespan, completed/failed/paused work, throughput by time window, energy/task with measurement coverage and uncertainty, performance/watt, foreground latency percentiles, worker placement changes, batch-size changes and time to resume after cooling. Check decisions do not oscillate inside the configured minimum interval, that threshold noise respects hysteresis, and that already-running attempts finish after admission pauses. Existing lease expiry, explicit cancellation and opt-in battery-drain behavior are separate causes of interruption.

## Deterministic replay

```sh
./target/release/mesh scheduler energy-evaluate \
  --dataset synthetic --workload-seed 7 --tasks 300 \
  > /tmp/mesh-energy-policy-replay.json
./target/release/mesh scheduler energy-evaluate \
  --dataset /tmp/controlled-energy-trace-v1.json \
  > /tmp/mesh-energy-policy-observations.json
```

`EnergyDataset` schema v1 contains `schema_version`, `provenance`, `simulated`, `config` and chronological `trials`. A trial has a unique `operation_id`, `task_class`, `available_at_unix_ms` and `alternatives`. Each alternative has an already-compatible `EnergyCandidate` (worker ID, telemetry or null, resource occupancy, baseline and transfer estimate), `observed_execution_ms`, optional `measured_energy` and optional `responsiveness_probe_p95_ms`. See the public Rust types for exact JSON fields. Unknown values must be null; do not insert zero energy. In physical datasets, `measured_energy` requires calibrated `joules`, instrument `source`, comparable `scope` and optional absolute `uncertainty_joules`. The local harness's raw integrals require instrument validation before entering that field.

All candidate outcomes for one logical operation must come from matched controlled trials. Keep every alternative's completion window before the next decision time; overlapping windows, repeated operation IDs, invalid readings, incompatible energy domains and synthetic data claiming physical measurements are rejected. Baseline/power inputs must be known before execution, independently of held-out outcomes. Only the selected outcome trains the scheduler after completion. Fresh, comparable telemetry is required for enabled protections.

The synthetic trace labels its source, severity and temperature as simulated estimates, provides configured power models, and deliberately has **no measured energy**. It exercises a cold start, a passive-worker slowdown/hot interval, and recovery. Reports include objective comparisons, observed task time, cold/sustained throughput, degradation decisions, worker switches, retained placements, measured-energy coverage, sensor scope/sources, conservative sums of supplied absolute instrument errors (or unknown when any are missing), predicted energy and optional probe statistics. Fixed traces do not model a policy changing future hardware temperature, so replay cannot establish causal energy or thermal improvement. Throughput excludes deliberate inter-trial cooldown, pauses and idle gaps; compare completed and paused counts alongside it. A separate live-cluster experiment supplies those causal results.

## Validation

Run the full locked workspace checks from [CONTRIBUTING.md](../../CONTRIBUTING.md), including Linux Mint verification, plus:

```sh
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s docs/benchmarks -p test_energy_thermal.py
cargo run --locked -p mesh-worker -- inspect
cargo run --locked -p mesh-worker -- telemetry --interval-ms 100 --samples 2
cargo run --locked -p mesh -- scheduler energy-evaluate --tasks 60
python3 docs/benchmarks/energy_thermal.py --worker ./target/debug/mesh-worker \
  --tasks 4 --interval-ms 100 --cooldown-secs 0 --output /tmp/mesh-energy-smoke.json \
  -- python3 -c 'sum(i*i for i in range(1000000))'
```

These short commands verify collection, replay and missing-instrument behavior. They are not sustained thermal experiments, calibrated energy measurements or evidence of policy superiority. The integration tests cover live CPU-reservation admission, streamed telemetry, thermal pause without cancellation, artifact/energy preference interaction and idempotent training. Hardware without instrumentation remains a named verification gap for energy/task and performance/watt.

The [November 30 implementation validation record](energy-thermal-validation.md) identifies the verified source revision, both environments, exact checks and remaining physical-research gaps.
