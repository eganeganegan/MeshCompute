# Online computational performance modeling

`mesh-scheduler` exposes an online, dependency-light predictor for choosing among already-compatible worker/backend candidates. Compatibility, resource admission, numerical contracts, leases, and result fencing remain controller responsibilities.

## Versioned records

`PerformanceRecord` schema version 1 records one completed attempt. IDs and quantities are explicit; unknown telemetry is `null`, never zero.

| Group | Fields |
| --- | --- |
| Work | operation ID, task family, input dimensions, logical input artifact sizes, staged encoded bytes, expected output bytes, pre-execution calibration baseline |
| Placement | worker ID, hardware fingerprint, backend, allocated CPU/memory/GPU resources |
| Timing | queue delay, input staging, execution, output transfer, observation time, success |
| State | optional peak memory, utilization in thousandths, thermal state, power state |

The hardware fingerprint contains a caller-owned stable ID plus architecture, CPU cores, memory, accelerator identity, and relative calibration. Change the ID when a hardware or firmware change invalidates prior exact history. Records with an unknown schema or invalid utilization/calibration are rejected. Failed attempts remain valid telemetry but do not train runtime statistics.

Raw records may be persisted by a controller telemetry adapter. The in-memory model intentionally retains only bounded sufficient statistics and is safe to update synchronously; durable filesystem or database writes must remain off asynchronous RPC executors.

## Prediction cascade

The public model supports six requested stages:

1. **Calibration baseline:** scale the task-family reference duration by the hardware calibration and current utilization, thermal, and power state.
2. **Historical average:** use the arithmetic mean for the exact task-family/worker/hardware/backend key.
3. **EWMA:** weight recent observations using configurable `alpha` (default `0.25`) so sustained changes replace old behavior.
4. **Input-size regression:** fit `execution = intercept + slope * (log(work units + 1) + log(input bytes + 1))` for an exact key.
5. **Hardware-feature regression:** fit log execution using an intercept, log work, log bytes, inverse calibration, log allocated CPUs, and utilization. A small ridge term and pivoted Gaussian elimination handle the fixed six-feature system.
6. **Uncertainty-aware estimate:** use the most specific supported model and residual dispersion. Sparse or unfamiliar combinations receive uncertainty at least as large as their expected total; detected EWMA/mean drift inflates it further.

Regressions fall back to EWMA and then calibration when there are too few samples or the inputs are rank-deficient. This is intentional: a simpler supported estimate is safer than an unstable sophisticated one.

The completion estimate is

```text
completion = queue delay + input transfer + execution + output transfer
conservative = completion + z * uncertainty
```

The orchestrator supplies current queued work, missing input bytes, output bytes, transfer rates, utilization, and power/thermal state in `PredictionQuery`. When transfer rates are unknown, the model uses the relevant observed EWMA. Exact cache hits should be represented as zero missing bytes.

## Selection and exploration

`OnlineSelector` ranks candidates by conservative completion time and stable worker/backend IDs. Every tenth decision by default is eligible for exploration. An explored candidate must have fewer than two exact samples and expected duration no more than 1.5 times the best expected candidate. These limits are configurable; an interval of zero disables exploration.

Exploration never relaxes eligibility. Callers must pass only candidates that already satisfy platform, backend, artifact, numerical-contract, and resource requirements. After completion, feed the selected `PerformanceRecord` back through `observe`. Do not train from alternatives that were not executed.

## Evaluation

The evaluator groups records by logical operation ID. All alternatives in a group are counterfactual outcomes for that operation. The first `training_operation_count` chronological operations train the initial model and are excluded from reported metrics. During evaluation, only a selected attempt is revealed to the online model, and only after its simulated finish time.

```sh
cargo run --locked --release -p mesh -- scheduler evaluate \
  --dataset synthetic --workload-seed 7 --tasks 10000
cargo run --locked --release -p mesh -- scheduler evaluate \
  --dataset docs/benchmarks/data/real-performance-v1.json
```

The synthetic generator includes heterogeneous CPU/GPU choices, input scaling, an evaluation-only worker for cold start, and a sustained mid-evaluation slowdown. The checked-in real schema-v1 dataset transcribes the Apple M4 loopback raw/RLE measurements in the benchmark guide. It is a format and regression fixture, not statistically sufficient evidence for production policy superiority.

Reports compare FIFO, weighted round-robin, least-loaded, predictive, and oracle scheduling. Metrics include mean absolute and percentage prediction error, cold-start error, post-change error, makespan, aggregate and per-worker utilization, exploration count, and mean decision overhead. Wall-clock decision overhead is inherently environment-dependent and is not a deterministic regression assertion.

## Assumptions and limitations

- Operations are independent and occupy one simulated lane per worker. Collective communication and topology are out of scope.
- Timing components are additive. The model does not yet represent overlapping transfers and compute.
- Input regressions compress multidimensional work into a log-scale scalar; task families must not mix incompatible algorithms under one name.
- Hardware regressions are observational, not causal. A calibration score cannot substitute for measurements of a new accelerator or backend.
- EWMA adapts only after completions arrive. Thermal and utilization readings allow an immediate conservative correction when callers can supply them.
- Uncertainty is a residual-derived operational bound, not a formally calibrated probability interval.
- Real counterfactual alternatives must be measured under comparable compiler, workload, cache, power, and network conditions. Keep training and evaluation operation IDs disjoint.
