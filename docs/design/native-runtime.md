# Native runtime

The `mesh` executable includes a controller, a worker daemon, and operator commands. See [README.md](../../README.md) for the local cluster example.

## Network setup

Loopback development uses two different random 32-byte hexadecimal secrets:
`MESH_OPERATOR_TOKEN` and `MESH_WORKER_TOKEN`. Remote listeners now require mutual
TLS, a client CA and a managed per-principal security policy. Clients use
`MESH_TLS_CERT`/`MESH_TLS_KEY` and verify the controller CA and hostname. HTTPS
workers require a persistent identity and a private execution policy. Follow the
complete [enrollment, roles and rotation procedures](security.md#managed-authentication-and-enrollment).
Shared development tokens do not authorize a remote listener.

An identity file keeps the same worker ID across daemon restarts. The worker creates it with mode 0600 if missing. Give each daemon its own file. Without the flag, the ID is stable during network reconnects and changes when the daemon restarts. Workers with expired leases remain visible as offline. Use `mesh nodes --after WORKER_ID --limit 100` to page through the registry.

## Submission and results

A command is an argument vector. For example, `mesh submit -- /bin/echo hello` invokes `/bin/echo` directly. To use shell syntax, name a shell explicitly. Every task gets a fresh mode-0700 working directory; the worker resolves relative paths there and passes inherited `PATH`, `HOME`, `TMPDIR`, `LANG`, and `LC_ALL` if set. Standard input is closed. Workloads must already be installed on the worker. By default a job targets the operator's OS and CPU architecture. Use `--os` or `--arch` to constrain a specific dimension, or `--any-platform` for a command available across worker platforms. See the [hardware and resources guide](hardware-resources.md) for worker capacity and request options.

Each stream retains its first 64 KiB. The worker continues draining excess output and reports truncation. After completion, `mesh logs JOB_ID` writes the two raw streams to the corresponding local streams. `mesh inspect JOB_ID` reports elapsed milliseconds and any exit code, terminating signal, or execution error. `mesh jobs --before JOB_ID --limit 100` pages through older jobs.

The CLI reuses a submission ID for one automatic retry after an unavailable controller or deadline. Pass `--request-id` with 32 hexadecimal characters to retry the same submission across CLI invocations. Reusing the same ID with different task contents is rejected.

## Job states

| State | Valid transitions |
| --- | --- |
| Queued | Running when a compatible worker acquires it. Cancelled on operator request. |
| Running | Succeeded or failed when the result is accepted. Cancelling on operator request. Lost on lease expiry, or queued again if another attempt was authorized. |
| Cancelling | Cancelled when a report arrives or the lease ends. |
| Succeeded, failed, cancelled, lost | Terminal. |

The controller uses an eight-second lease by default. Workers reconnect with capped backoff and resume their still-valid session after a controller restart. A job can execute repeatedly when retries are enabled, and a lease can end before execution starts. See [fault tolerance](fault-tolerance.md) for delivery semantics, worker maintenance, retry classes, and application checkpoints.

## Validation and capacity

```sh
cargo test --locked -p mesh --test cluster
cargo test --locked --workspace
```

The cluster tests launch the actual binaries on dynamically assigned loopback ports and exercise dispatch, concurrency, result capture, cancellation, restart, and lease loss. Workers default to one concurrent job. Administrators can raise concurrency within their reservation capacity. The controller bounds global connections and request rates, per-connection concurrency, artifact transfers and storage, and outstanding jobs. SQLite serializes short transactions; output bounds keep individual reports small. Event/log retention is configurable, while database job history still requires an operator storage policy. See the [capacity contract](security.md#protocol-and-capacity-policy) and [backup/upgrade procedures](../operations.md).
