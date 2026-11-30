# Scheduling policies, arrays, and simulation

`mesh-scheduler` is a deterministic policy library with no controller, database, accelerator SDK, or async-runtime dependency. `SchedulingPolicy::schedule` accepts a snapshot containing pending tasks, dependency edges and completed tasks, worker capabilities and currently available resources, per-class/per-worker execution history, data locality, worker success statistics, and `UserPolicy`. It returns placements with predicted start and finish times and a human-readable explanation.

Compatibility is a hard constraint: OS, architecture, backend, labels, reliability, and all four resource dimensions must fit. Unknown or zero performance and network readings are conservatively clamped to one for prediction; zero reliability is ineligible. Tasks with incomplete dependencies are not ready. Stable submission time, task ID, and worker ID ordering breaks ties, so equivalent snapshots produce equivalent output.

## Policy assumptions

Let task `i` request resource vector `r_i`, worker `j` have available vector `a_j`, calibrated relative performance `p_j` (1000 is baseline), reliability `q_j` in successes per million, historical mean `h_ij`, non-local input bytes `b_ij`, non-local artifact count `k_ij`, network rate `n_j`, measured latency `l_j`, and bytes already queued for transfer `x_j`.

The compute prediction is

```text
base_ij = h_ij when sampled, otherwise ceil(estimate_i * 1000 / p_j)
C_ij = ceil(base_ij * 1,000,000 / q_j)
```

and transfer time is `T_ij = ceil(1000 * (b_ij + x_j) / n_j) + k_ij * l_j`. Fully cached inputs have zero transfer cost and do not inherit existing transfer pressure. Arithmetic is saturating integer arithmetic to avoid platform-dependent floating-point tie behavior.

- **FIFO** orders ready tasks by `(submitted_at, task_id)` and uses stable worker order.
- **Round-robin** rotates stable worker order from the supplied cursor. The controller should persist or derive the cursor when it adopts this policy.
- **Weighted round-robin** minimizes `(historical completions + assignments in this pass) / weight`. Worker CPU capacity is the default weight; users may override it.
- **Least-loaded** minimizes used CPU fraction, then active-task count, predicted duration, and worker ID.
- **Resource-aware bin packing** minimizes the sum of normalized residual capacity across every requested CPU, memory, GPU-count, and GPU-memory dimension, then stable residual and worker-ID tie-breaks.
- **Earliest predicted completion** minimizes `C_ij + T_ij` plus a configurable reliability penalty. It uses historical means when samples exist and calibration otherwise.
- **Priority** orders descending integer priority, then FIFO.
- **Conservative backfilling** gives every earlier compatible task a reservation derived from predicted running-task completion events. A later task may use a worker only when it finishes before every earlier reservation it could affect. Duration estimates must therefore be conservative if reservation guarantees matter.
- **Aging** uses `effective_priority = priority + floor(wait_ms / aging_interval_ms)`, then FIFO, preventing an indefinitely waiting eligible task from being overtaken forever.

External code can implement `SchedulingPolicy` for a user-defined policy while reusing the public normalized input types. Custom policies must provide their own deterministic tie-breaks if reproducibility is required.

## Live artifact placement

The controller keeps FIFO task ordering and compares currently eligible workers for each task with declared inputs. It sums the estimated compute and transfer time, breaking ties by worker ID. Worker heartbeat snapshots supply cache contents, bandwidth, startup latency, and active download bytes. The controller deduplicates input digests and includes directory members in the estimate. Optional floating-point calibration scales a one-second compute baseline. Tasks without declared inputs retain the existing pull behavior.

## Job arrays

```sh
mesh submit --array inputs/*.dat --array-concurrency 32 --array-queue 32 \
  --attempts 3 -- program '{input}'
```

The shell may expand the input list, or a quoted filename pattern may be expanded by `mesh`. Inputs are sorted and deduplicated. The CLI lazily submits at most `min(array-concurrency, array-queue)` children, polls only those children, and materializes more as terminal results arrive. `{input}` is replaced in every command argument without invoking a shell. Each failed, lost, or cancelled member is retried up to `--attempts`; successful children are never repeated. Progress goes to stderr, and stdout contains aggregate counts plus every terminal child job ID and result.

This bounds controller queue growth and supports partial result collection. The CLI must remain active to materialize unsubmitted members. Stopping it does not cancel children already accepted by the controller.

## Dynamic scheduling

Workers can register or expire while work is queued. Unstarted tasks have no worker ownership and can be selected by any later compatible worker. Running native processes remain attached to their leased worker; expiry follows the existing retry/fencing rules and never assumes process migration. The simulator models worker join, leave, recovery, and redistribution at topology events.

## Online performance prediction

For workload-aware worker/backend selection, use the versioned observation, model, and bounded-exploration APIs described in [online computational performance modeling](performance-modeling.md). The legacy `ExecutionHistory` mean remains part of deterministic policy snapshots for compatibility. New integrations should use `OnlinePerformanceModel` when input shape, backend, live utilization, and uncertainty are available.

## Discrete-event simulator

The built-in standard workload uses a seeded integer generator, burst arrivals, heterogeneous CPU/GPU capacities and performance, input locality, network transfer delay, reliability failures, retry recovery, resource contention, and configured scheduling overhead. Event time advances to arrivals, completions, worker topology changes, or recovery.

Metrics are:

- **makespan:** last simulated event time minus time zero;
- **utilization:** requested CPU-milliseconds divided by online CPU-capacity-milliseconds;
- **fairness:** Jain's index over successful completions per worker, scaled to parts per million;
- **throughput:** successful tasks per simulated hour;
- **starvation:** waits over four times the run's mean wait;
- **mean wait:** assignment time minus the member's latest queue time.

Reproduce one run or compare all policies:

```sh
cargo run --locked --release -p mesh -- scheduler simulate \
  --policy earliest-completion --seed 7 --workload-seed 1 --tasks 10000
cargo run --locked --release -p mesh -- scheduler compare \
  --seed 7 --workload-seed 1 --tasks 10000 > /tmp/mesh-policy-comparison.json
```

Record the source revision, compiler, command, seeds, task count, and output. Simulator results compare model behavior; they are not physical-cluster performance claims.

See [energy and thermal scheduling](energy-thermal-scheduling.md) for opt-in live objectives, resource protections and sustained assignment batching.
