# Fault tolerance

## Execution delivery

Mesh uses retryable delivery with at-most-one committed terminal outcome per job. Acquisition is replayable. A command may run zero times if an assignment expires before launch, or more than once after worker loss, expiry, or a partition. A lost job might have run to completion. Keep writes inside the attempt's staged work directory, or make external side effects idempotent. `MESH_EXECUTION_ID` contains the 32-character hexadecimal attempt identifier for application logs and provenance.

The controller accepts a result only for the active worker session, attempt number, and execution ID. It commits the result and receipt or queues an authorized retry in the same SQLite transaction. Identical reports from the original session acknowledge the recorded transition even after reassignment or restart. Conflicting or stale reports fail. Uploaded content alone grants no authority to publish a result. A successful result must include every declared output.

With the default eight-second lease, a worker heartbeats roughly once a second. It becomes suspect halfway through its lease and offline at expiry. Suspect workers stop receiving new assignments. For recovery-aware workers, heartbeats extend only running, staging, or uploading attempts the worker acknowledges. An assignment lost before delivery can be acquired again with the same execution ID until its deadline. Workers use both monotonic and wall-clock deadlines and stop locally before expiry. A short outage can preserve the active session. Once a lease expires, a later heartbeat cannot revive that attempt.

## Retry policy

`--attempts N` sets the total execution budget, including the first attempt. Mesh allows 1–5 attempts and defaults to one. An unused budget authorizes retries for expired leases and worker-initiated interruptions. Other classes have the following behavior.

| Failure class | Retry behavior |
| --- | --- |
| Lease lost or interrupted | Retry within the attempt budget. An exhausted lease becomes `lost`. |
| Application exit | Retry only a nonzero exit code explicitly listed in `--retry-exit-codes`. A signal or missing executable is terminal. |
| Worker or transfer error | Retry only with `--retry-worker-errors`. Brief transfer disconnects retry within the active attempt first. |
| Integrity error or cancellation | Terminal. Corrupt checkpoint candidates are skipped during restoration. |

The delay starts at one second and doubles after each failed attempt, up to 30 seconds by default. Use `--retry-initial-ms` and `--retry-max-ms` to change these bounds. The controller persists `retry_at_ms` so a restart preserves the delay. `mesh inspect JOB_ID` shows the current or most recent execution ID, last failure class, retry time, and most recently published checkpoint. Use `--attempts` only for jobs safe to repeat. Array jobs with an explicit retry or checkpoint policy use controller-managed retries per array member.

## Application checkpoints

A checkpoint spec gives a relative work-directory path, application format/version identifier, discovery interval, and complete resume argument vector. Mesh creates an isolated work directory for checkpoint-enabled jobs. The application writes a complete restart file to a temporary path in that directory and renames it atomically onto the checkpoint path. Do not modify the published file in place. Use one regular file per checkpoint, packaging any multiple-file application state into that file. Publish after an application-consistent boundary and choose an interval that fits checkpoint size, storage bandwidth, and recomputation cost.

```sh
mesh submit --attempts 3 \
  --checkpoint state/restart.bin --checkpoint-format simulation-v1 \
  --checkpoint-interval-ms 15000 \
  --resume-argv '["/opt/simulation/run","--config","input.dat","--restart","{checkpoint}"]' \
  --input "$CONFIG_DIGEST=input.dat" --output trajectory.bin \
  -- /opt/simulation/run --config input.dat
```

The worker discovers files periodically, snapshots and hashes them, then uploads them to the controller. Only the current attempt can publish a verified artifact reference. After failure, the next worker checks the retained compatible candidates newest first, stages the first verified file at the configured path, and substitutes `{checkpoint}` into the resume argv without shell interpretation. If no candidate is usable, it runs the original command. Mesh checks SHA-256, size, and declared compatibility. The application owns restart-file semantics and format validation.

The default requires identical OS, CPU architecture, and assigned GPU backend (or CPU). Use `--checkpoint-portable` only when the application explicitly supports that restart format across the requested platforms. The task's normal platform restrictions still apply. GPU backend must still match. Use executable requirements and worker labels for constraints such as an application build, ABI, or device generation. Process memory, kernels, and device execution state are outside the checkpoint interface.

Mesh retains three checkpoint references per compatible platform and backend group and deduplicates equal bytes. Immutable objects, including unreferenced checkpoints and aborted result blobs, can accumulate in the controller store. The worker keeps one checkpoint snapshot in temporary transfer storage at a time. Large files cost sequential copy and hash IO at discovery and verification. A checkpoint becomes recoverable after publication, so lost computation can include both the discovery interval and upload time.

## Maintenance and shutdown

Use a persistent worker identity so maintenance applies across daemon restarts.

```sh
mesh nodes
mesh worker drain WORKER_ID
mesh worker restore WORKER_ID
mesh worker remove WORKER_ID
```

Drain stops new assignments and lets running work finish. Wait for `active_attempts` to reach zero before maintenance. Restore re-enables scheduling. Remove revokes the active session, expires its assignments, and blocks that identity until restored. Worker SIGTERM and Ctrl-C stop acquisition and allow `--drain-grace-secs` (default 30) for current work. When the grace ends, the worker stops process groups and attempts to report before disconnecting. `--drain-battery-percent N` uses available power telemetry to start the same drain on low battery. AC power or battery recovery above the configured threshold plus five points clears the local drain. An abrupt battery shutdown uses ordinary lease expiry. Laptop sleep uses the heartbeat and wall-clock expiry paths.

On Linux, the worker also requests a parent-death signal for the direct child. A hard daemon kill can leave descendants or independently detached processes alive, particularly on macOS. Controller fencing still applies. For orderly controller shutdown, Mesh stops accepting connections and gives active RPCs a short grace period. Live assignments remain recoverable until their persisted deadlines. SQLite startup verifies structural and relational invariants, decodes active job and checkpoint state, and preserves durable transitions. Artifact uploads resume from their recorded byte prefix. Use local storage for the database and artifact store.

## Validation and measurement

Run the [contribution checks](../../CONTRIBUTING.md) and the process harness on a host that allows loopback sockets.

```sh
cargo test --release --locked -p mesh --test cluster fault_ -- --nocapture --test-threads=1
python3 docs/benchmarks/fault_injection.py --iterations 3
```

The harness exercises a severed TCP connection, worker and controller kill, interrupted result upload, duplicate and delayed messages, corrupted checkpoints, and drain/restore/removal. Each scenario asserts task outcomes before reporting metrics. The runner records source revision, dirty state, platform, and Rust version. It reports task success counts and percentages separately for each scenario, with recovery latency and lost work where measurable. For a short partition, recovery is time from restoring the link to the next heartbeat. For a worker kill, recovery is time to replacement assignment. Lost checkpoint work is the number of completed application steps between the newest recorded local state and the accepted restart file.
