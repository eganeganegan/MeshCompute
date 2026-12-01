# 0014. Bounded runtime monitoring and optional operator interfaces

**Status** Accepted

## Context

Operators need consistent task, worker, scheduler and resource information without introducing a second scheduler, exposing unauthenticated administrative APIs, or storing every hardware sample. Worker discovery, runtime telemetry, cache accounting and local durable workflows already have different availability and provenance contracts.

## Decision

Add authenticated, additive `mesh.v1` monitoring/configuration RPCs. Their JSON envelopes declare schema version 1 and use bounded pages, explicit truncation and event cursor gaps. Advertise `monitoring_protocol=1`; older controllers return Unimplemented. Keep database work in the existing blocking database slot. Migrate SQLite to version 5 with transactional, bounded state-transition records. Use existing execution IDs as cross-service attempt correlation IDs; submissions use job IDs until assignment. Preserve authoritative task results independently of bounded log retention.

Record accepted transitions, worker maintenance actions and the actual assignment reason. Read-only scheduling explanations inspect compatibility and current reservations without calling the stateful energy selector. Existing recorded energy decisions retain their estimates and uncertainty; arbitrary native commands do not acquire invented performance predictions. Hardware readings retain their timestamps, source, kind and uncertainty. Old, future-dated, offline and absent readings are unavailable for live metric export.

Publish bounded stdout/stderr prefixes from workers separately from heartbeat and result reporting. Fence publication by worker identity/session, job, attempt and execution ID. Failed or slow publication cannot block subprocess execution or lease renewal. Final accepted reports replace live prefixes. Legacy controllers/workers continue using completion-only logs.

Keep the CLI available by default. Gate Ratatui and the loopback-only Axum gateway behind `tui` and `web`. Both use the controller's operator API. The gateway has one sampler, shares the latest sample using reference-counted watch channels, emits top-level SSE deltas and bounds concurrent HTTP/stream consumers. Assets have no CDN, framework, build step or external requests. Browser tokens remain in memory and are never embedded in assets or URLs. Administrative writes require the operator bearer token; there are no cookie credentials or permissive CORS rules.

Local workflow state plus its validated definition can be attached explicitly at the gateway; validate matching definition hashes and label it as local-engine data. Benchmark files can be attached with provenance shown verbatim. Neither is represented as controller-orchestrated state. Missing sensors, peer links, workload models and benchmark sources remain unavailable.

Use bounded lossy JSON diagnostic logging. Optional `otel` exports sampled task spans using a bounded asynchronous OTLP batch queue; it is inactive unless explicitly enabled.

## Consequences

Monitoring is intentionally incomplete across pruned history or pages, and communicates those bounds. It is not an accounting archive. SQLite keeps reusable allocated pages; row pruning does not immediately shrink the database file. Existing job metadata/results remain durable. Schema-5 databases cannot be opened by older binaries; take a database backup before upgrading.

The gateway serves HTTP only on loopback; use an SSH tunnel. Default builds do not contain the web/TUI or OTLP dependencies and continue to require no accelerator SDK. Browser/TUI rendering and sampling are downstream of execution. Small-loopback measurements do not establish overhead bounds for every cluster size, storage device or accelerator workload; use the documented comparison harness on production-representative workloads.

See [runtime monitoring](../design/runtime-monitoring.md).
