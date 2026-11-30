# 0010. Lightweight online performance models and bounded exploration

**Status** Accepted

## Context

Heterogeneous placement needs estimates for queueing, transfer, execution, and output publication. Calibration alone cannot represent task-specific behavior, while unqualified historical averages become stale under contention, thermal throttling, or power-mode changes. A general machine-learning runtime would enlarge default builds and make placement behavior harder to explain before measured evidence justifies that cost.

Performance evaluation is also vulnerable to leakage: training on the same logical operations used for reported scheduling results, or revealing counterfactual completion times to a policy, produces misleading comparisons.

## Decision

Keep performance modeling in the SDK-independent `mesh-scheduler` crate. Version every observation and dataset. An observation identifies the task family, shape and artifact sizes, worker and hardware fingerprint, backend, allocation, four completion-time components, optional peak memory, and optional utilization, thermal, and power state.

Maintain bounded sufficient statistics rather than raw history. Expose calibration, historical mean, exponentially weighted mean, single-variable input-size regression, fixed-feature hardware regression, and uncertainty-aware prediction. Models fall back through those stages when sample support or matrix rank is insufficient. Unknown combinations receive conservative uncertainty. Recent divergence between the full mean and EWMA inflates uncertainty.

The selector minimizes conservative completion time in normal operation. At a configurable interval it may choose an under-sampled eligible worker/backend combination, but only when its expected duration is within a configured slowdown bound. Compatibility remains a hard constraint outside the model.

Evaluate chronological, disjoint training and evaluation operation IDs. Only the selected record becomes visible to an online policy, and only after its simulated completion. Compare predictive placement with FIFO, weighted round-robin, least-loaded, and a counterfactual oracle. Report error, makespan, utilization, cold-start and post-change error, exploration, and measured decision overhead.

## Alternatives

A large ML framework was rejected because fixed-size regressions and online statistics cover the initial feature set without native dependencies or opaque model artifacts. Retaining every record inside the model was rejected because memory and update cost would grow indefinitely; durable raw observation storage belongs to controller telemetry adapters. Random unrestricted exploration was rejected because it can impose unbounded user-visible slowdown.

## Consequences

Prediction and update cost are independent of observation count apart from the number of task/worker/backend keys. Coefficients and fallbacks remain inspectable. Hardware regressions can share evidence across workers, while exact EWMA keys preserve worker-specific adaptation.

The current model assumes independent tasks and additive queue, input, execution, and output times. It does not model correlated network contention, NUMA topology, collective communication, preemption, or concurrent accelerator interference. Counterfactual dataset alternatives must be gathered under comparable conditions; the included real dataset is deliberately small and its two transfer modes were measured in separate trials.
