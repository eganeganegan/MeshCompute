# Runtime monitoring and administration

All views read functioning controller/worker records. There are no sample workers, fabricated sensor readings or seeded benchmark charts. The CLI emits JSON by default, including when `--json` is specified. Existing `mesh nodes`, `mesh jobs`, `mesh inspect`, `mesh logs`, artifact commands and `mesh worker drain|restore|remove` remain available.

## Commands

Set `MESH_CONTROLLER`, `MESH_OPERATOR_TOKEN`, and `MESH_CA` as appropriate, following the native runtime guide. Monitoring uses the same authentication and controller TLS policy as other operator commands. Tokens are never command arguments.

```sh
mesh monitor status --json
mesh monitor workers --limit 100
mesh monitor worker WORKER_ID
mesh monitor resources
mesh monitor queue
mesh monitor history --after-event 42 --limit 100
mesh monitor history --follow
mesh monitor trace JOB_ID
mesh monitor logs JOB_ID --follow
mesh monitor performance
mesh monitor explain JOB_ID
mesh monitor artifacts
mesh monitor artifact SHA256_DIGEST
mesh monitor drain WORKER_ID
mesh monitor restore WORKER_ID
mesh monitor config
mesh monitor config --set retention.json
mesh monitor metrics
mesh monitor workflow --run-dir RUN_DIRECTORY --definition WORKFLOW.yaml
```

`--controller URL` and `--ca PEM` override environment settings. `--limit` is 1–200. `--before-job` walks descending task pages; `--after-worker` walks worker IDs. `--after-event` walks ascending event IDs. Without an event cursor the newest bounded window is returned in chronological order. `paging.*_truncated` identifies additional pages; `event_gap` means the requested cursor predates retained history. Consumers must persist their last observed event ID and handle gaps. IDs are 64-bit integers; JavaScript consumers should avoid IDs above its exact integer range when integrating externally.

Snapshots include cluster-wide state counts and a bounded recent task window, plus a separate queued/active window. Workers include exact active reservation totals, admission capacity, heartbeat health, telemetry provenance, sample freshness and cache/transfer counters. Reservations are not measured utilization. Memory pressure is not memory occupancy. Performance statistics explicitly cover successful durations in the returned window, rather than pretending to be a complete cluster benchmark. A task's `reason`/explanation and transition log contain the actual recorded assignment reason; live eligibility is a separate read-only view, and energy/thermal gates may impose further restrictions.

## Retention and costs

A strict configuration file contains all three fields:

```json
{"max_events":4096,"log_jobs":256,"retention_ms":86400000}
```

Limits: 64–65,536 event rows, 1–4,096 jobs with logs, 60 seconds–7 days retention. Defaults are 4,096 events, 256 jobs, 24 hours. Configuration persists across controller restarts. Lowering limits prunes immediately. Maintenance prunes age-expired rows/logs every 500 ms. Each stream retains at most its first 64 KiB, continues draining the child pipe, and flags truncation. Live records are bounded by active tasks and the configured job limit; final logs are independently bounded by that limit. Retention covers monitoring data and log bytes, not durable task metadata, results, artifacts or operator-owned benchmark/workflow files. SQLite reuses freed pages; it does not automatically vacuum the database.

The worker appends to an in-memory bounded prefix and attempts publication at most once per second, with a 500 ms timeout and no unbounded retry queue. It suppresses unchanged prefixes and drops the publisher when execution ends. Publication is isolated from heartbeat and report acknowledgement. Final results replace best-effort live logs. `logs --follow` emits changed JSON prefixes until terminal state; it is not a raw byte-tail protocol. Use existing `mesh logs` to retrieve original retained bytes. Logs from older workers become available only on completion; absent/expired logs explicitly report unavailable. Log storage is cleared at attempt transitions so a new attempt cannot read an older attempt's live prefix.

Structured runtime diagnostics go to stderr through a bounded 256-line lossy writer. A slow stderr sink drops diagnostics rather than stalling execution. Accepted task transitions remain in SQLite independently of diagnostic delivery. CLI validation failures preserve the existing stderr error format. Restrict `RUST_LOG` to suitable levels; verbose diagnostics consume more CPU. Controller/store operations remain on the blocking database slot.

## Optional interfaces

```sh
cargo build --locked -p mesh --features web,tui
mesh monitor web --listen 127.0.0.1:8080
mesh monitor tui
```

Open the printed dashboard URL and enter the operator token. It remains in browser memory, with no local storage, URL token, external fonts or analytics. API and SSE requests require `Authorization: Bearer TOKEN`. HTTP listening is restricted to loopback; for remote use, tunnel that port with SSH. Controller connections still use normal TLS/CA validation. Responses disable caching and use a restrictive CSP. The gateway exposes authenticated GET `/api/snapshot`, `/api/events`, `/api/query`, `/api/trace/JOB_ID`, `/api/logs/JOB_ID`, `/api/metrics`, POST `/api/worker/ID/drain|restore` and PUT `/api/config`.

The dark dashboard uses compact tables, native scrolling, keyboard-accessible controls, worker paging, task filtering/paging, task inspection/live prefixes, drain/restore, retention configuration, registered controller–worker topology, task attempt timelines, transfers/cache, thermal/power readings, performance statistics and recorded scheduler estimates. Timelines show assignment-to-report/expiry controller timestamps, not inferred kernel start/end times. Peer-network links are unavailable because the runtime does not report them. Missing sensors stay unavailable, and readings more than 10 seconds old, future-dated, or associated with an offline worker are not live metrics. Worker cache counters are last reported cumulative values, not measured instantaneous throughput.

The gateway samples once every 2 seconds by default, irrespective of browser count (`--interval-ms` 1,000–60,000). It shares one latest snapshot, sends changed top-level fields over SSE, and skips queued samples for slow clients. Limits are 8 concurrent API requests, 32 SSE consumers, 4 MiB controller JSON responses and 4 KiB configuration bodies. Browser background tabs suspend streaming and reconnect with a fresh snapshot; disconnects mark retained displays stale. Large clusters should use smaller pages or a larger interval. Explicit truncation is shown, and metric export includes a worker-window truncation gauge.

Ratatui refreshes on samples/input, rather than a continuous redraw loop. Tab switches workers/jobs/events/metrics; arrows select rows, Enter inspects, `l` requests logs, `e` requests a scheduling explanation, `d` drains and `r` restores a selected worker. `n` pages, `0` returns to the first window, PageUp/PageDown scroll details, and `q`, Escape, Ctrl-C or SIGTERM exits. Requests run outside the input loop. Input closure exits without a busy loop. Terminal mode is restored on normal errors and through Ratatui's panic hook. Interactive stdin/stdout are required; use JSON for pipes.

Attach functioning local workflow and historical benchmark data explicitly:

```sh
mesh monitor web --workflow-run RUN_DIRECTORY --workflow-definition WORKFLOW.yaml \
  --benchmark-results RESULTS.json
```

The workflow definition hash must match the durable run state. DAGs support at most 4,096 expanded tasks and show real dependency edges and task states. Workflows remain local-engine executions. The gateway rereads attached local records off its async executor. Benchmark JSON is capped at 2 MiB and displayed verbatim with operator-supplied provenance; attach reports containing the source revision, environment, conditions and measured results from the benchmark guides. Absent sources or failed reads are labeled unavailable. Worker calibration is displayed separately from historical benchmark reports.

Prometheus text exposition is available through `mesh monitor metrics` and authenticated `/api/metrics`. It exports task state counts, worker liveness, sample timestamps, reserved resources, CPU/GPU utilization, memory pressure, per-domain temperature/power, cache and network counters. Unsupported, offline and stale sensor series are omitted instead of exported as zero. Per-worker series cover the returned page; cluster task-state counts cover all persisted jobs. The sample timestamp allows scrape consumers to detect a stale gateway, and controller outages return HTTP 503 for metrics.

## Optional OpenTelemetry

```sh
cargo build --locked -p mesh --features otel
MESH_OTEL=1 OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4317 mesh worker start
```

Enable it independently for the processes to trace. `MESH_OTEL=1` in a binary without `otel` is an explicit error. Task spans cover worker staging, process execution and result/artifact preparation and carry job, attempt and execution IDs. Controller scheduler/report logs carry the same execution ID. This attribute provides correlation across processes; distributed parent trace context is not propagated by the worker protocol. OTLP uses a bounded 256-span batch queue, 64-span export batches, 2-second timeout and 10% trace-ID sampling, with current-thread-safe asynchronous export. It does not enable exporting every hardware sample. Collector retention is configured at the collector; MeshCompute stores no OTLP archive.

## Validation and measurement

Run all CONTRIBUTING checks on macOS and Linux Mint, plus:

```sh
cargo clippy --locked -p mesh --all-targets --all-features -- -D warnings
cargo test --locked -p mesh --all-features
cargo build --locked -p mesh --all-features
node --check crates/mesh/src/monitor/dashboard.js
python3 docs/benchmarks/monitoring.py --mesh target/release/mesh --tasks 16 --samples 3
```

Build the benchmark binary with `cargo build --locked --release -p mesh --features web`. The harness compares identical native CPU batches with the gateway absent/present and one real SSE subscriber. Use `--baseline-mesh PATH --baseline-revision SHA` for a pre-monitoring release binary built with the same toolchain/profile, to measure the core monitoring change as well. Reports include environment, binary hash, source revision, dirty status, individual trials, median elapsed times, task durations and point RSS samples. Do not infer production overhead from a small fixture or use correctness-test duration as a benchmark. For browser QA, `--preview` starts a disposable real runtime and prints its ephemeral connection credentials; stop it after inspection.

The [validation record](../validation/runtime-monitoring.md) lists verified revisions, platform/toolchain details, real-runtime checks, measurements and remaining verification gaps.
