# 0005. Separate deterministic scheduling policy from orchestration

**Status** Accepted

## Context

Placement now needs to compare heterogeneous workers using compatibility, available resources, measured performance, locality, and reliability. Controller orchestration also owns durable assignments, retries, leases, and result fencing. Combining both responsibilities would make policy experiments depend on a live controller and placement difficult to reproduce.

## Decision

Put normalized scheduling inputs and deterministic policies in the SDK-independent `mesh-scheduler` crate. A policy receives pending tasks, dependency completion, worker capabilities and availability, execution history, data locality, worker statistics, and user policy parameters. It returns explicit task-to-worker decisions with predicted times and explanations. Stable task and worker identifiers break ties.

The controller remains the authority for assignments and does not migrate running processes. The initial production acquisition path used FIFO. [ADR 0006](0006-content-addressed-artifacts.md) adds locality-aware worker selection for tasks with declared inputs. The scheduler simulator provides a comparison entry point for the scheduling policies. Job arrays use the existing submission and lease protocol through a bounded lazy producer.

## Alternatives

Embedding policies directly in the SQLite assignment transaction would couple simulation to persistence and worker pull order. Introducing a separate scheduler service now would add another failure domain before controller throughput requires it. Migrating arbitrary running processes was rejected because native subprocess state is not portable.

## Consequences

Policies can be tested and benchmarked without a cluster or accelerator SDK. Controller integration can evolve without changing policy math. Array submission currently requires the submitting CLI to remain active; accepted child jobs and partial results remain durable in the controller. A future durable workflow parent may take over array materialization when the workflow milestone introduces its persistence rules.
