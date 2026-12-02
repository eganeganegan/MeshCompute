# 0008. Versioned durable workflows and explicit reproducibility

**Status** Accepted

## Context

MeshCompute needs to describe and execute dependency graphs that are not tied to one scientific discipline. Workflow expansion, dependency readiness, recovery, and caching must remain deterministic even when tasks target heterogeneous backends. Native commands can also observe files, networks, clocks, and services that are not captured by their arguments.

## Decision

Define a strict version `1` YAML workflow format in the `mesh-workflow` crate. The authored format declares commands, dependencies, artifact bindings, environment, resources, backend constraints, scatter, Cartesian parameter sweeps, gather fan-in, conditions, retries, and checkpoints. Expansion produces stable instance identifiers and a validated acyclic plan before any command starts.

Persist run state and per-task provenance outside task working directories with atomic replacement. A resumed run verifies the recorded hashes of successful outputs; valid tasks remain complete and invalid, interrupted, failed, or cancelled tasks become eligible to run again. Dependency failures block descendants. Cancellation uses a durable marker observed by both the scheduler and running native processes.

Execution is backend-neutral at the plan and state boundaries. The first entry point is a native subprocess backend in `mesh-workflow`; it enforces OS, architecture, CPU, label, and accelerator compatibility that it can prove. The workflow format keeps backend requests explicit for a later controller adapter.

Result caching is disabled by default. A task may opt in only with `deterministic: true` and an explicit executable version. Its signature includes the workflow hash, task definition, input hashes, parameters, environment, executable and runtime versions, worker OS and architecture, backend, random seed, and explicitly tracked external state. The engine cannot prove that arbitrary native code has declared every external dependency, so operators must not enable caching for tasks that consult untracked state.

## Alternatives

Embedding a domain-specific language for one scientific field would make other workloads second-class. Inferring dependencies from file paths is ambiguous and makes cycle diagnostics weak. Automatically caching every successful command was rejected because native programs commonly depend on state outside declared artifacts. Keeping workflow state only in memory was rejected because it cannot support controller or operator restart.

## Consequences

The strict schema rejects unknown fields and incompatible versions early. Scatter and sweep expansion can grow graphs multiplicatively, so validation and scheduling overhead are benchmarked separately. Native execution is immediately useful and reproducible, while distributed controller submission remains a backend integration rather than a format change. Durable state contains paths and provenance and therefore should be protected as operational metadata.

[ADR 0017](0017-local-workflow-attempt-recovery.md) defines ownership of a local run, isolation between attempts, and recovery from committed artifacts.
