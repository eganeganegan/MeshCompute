# Native runtime

The `mesh` executable includes a controller, a worker daemon, and operator commands. See [README.md](../../README.md) for the local cluster example.

## Network setup

Use two different random 32-byte secrets, encoded as hex. Set `MESH_OPERATOR_TOKEN` on the controller and operator clients. Set `MESH_WORKER_TOKEN` on the controller and workers. Loopback development permits plaintext gRPC. For multiple machines, provide a server certificate and private key to the controller. The certificate must cover the hostname in the client URL.

```sh
mesh controller start --listen 0.0.0.0:50051 --db mesh.db \
  --tls-cert server.pem --tls-key server.key
mesh worker start --controller https://controller.example:50051 --ca cluster-ca.pem \
  --identity ~/.mesh-worker.key --name compute-01
MESH_CONTROLLER=https://controller.example:50051 MESH_CA=cluster-ca.pem mesh nodes
```

An identity file keeps the same worker ID across daemon restarts. The worker creates it with mode 0600 if missing. Give each daemon its own file. Without the flag, the ID is stable during network reconnects and changes when the daemon restarts. Workers with expired leases remain visible as offline. Use `mesh nodes --after WORKER_ID --limit 100` to page through the registry.

## Submission and results

A command is an argument vector. For example, `mesh submit -- /bin/echo hello` invokes `/bin/echo` directly. To use shell syntax, name a shell explicitly. The worker resolves relative paths from its working directory and passes inherited `PATH`, `HOME`, `TMPDIR`, `LANG`, and `LC_ALL` if set. Standard input is closed. Workloads must already be installed on the worker. By default a job targets the operator's OS and CPU architecture. Use `--os` or `--arch` to constrain a specific dimension, or `--any-platform` for a command available across worker platforms. See the [hardware and resources guide](hardware-resources.md) for worker capacity and request options.

Each stream retains its first 64 KiB. The worker continues draining excess output and reports truncation. After completion, `mesh logs JOB_ID` writes the two raw streams to the corresponding local streams. `mesh inspect JOB_ID` reports elapsed milliseconds and any exit code, terminating signal, or execution error. `mesh jobs --before JOB_ID --limit 100` pages through older jobs.

The CLI reuses a submission ID for one automatic retry after an unavailable controller or deadline. Pass `--request-id` with 32 hexadecimal characters to retry the same submission across CLI invocations. Reusing the same ID with different task contents is rejected.

## Job states

| State | Valid transitions |
| --- | --- |
| Queued | Running when a compatible worker acquires it. Cancelled on operator request. |
| Running | Succeeded or failed when the result is accepted. Cancelling on operator request. Lost on lease expiry, or queued again if another attempt was authorized. |
| Cancelling | Cancelled when a report arrives or the lease ends. |
| Succeeded, failed, cancelled, lost | Terminal. |

Heartbeats renew worker leases. Workers reconnect with capped backoff and stop their local process group if they cannot renew before their local deadline. The controller uses an eight-second lease by default. Controller restart preserves queued jobs, active assignments until their recorded leases expire, and terminal results. A worker can renew a still-valid lease after restart. Keep the database on local storage and run one controller per database.

Cancellation signals the Unix process group and waits for the direct child. A process that creates a separate session can escape this group. An abrupt host or daemon crash can leave local processes running. The controller distinguishes a lost result and never infers success from an expired lease. By default only one attempt is allowed. Set `--attempts` up to five for jobs that can safely repeat after lease loss. A nonzero process exit does not trigger retry.

## Validation and capacity

```sh
cargo test --locked -p mesh --test cluster
cargo test --locked --workspace
```

The cluster tests launch the actual binaries on dynamically assigned loopback ports and exercise dispatch, concurrency, result capture, cancellation, restart, and lease loss. Workers default to one concurrent job. Administrators can raise concurrency within their reservation capacity. The controller applies a per-connection RPC concurrency limit. SQLite serializes short transactions, and output bounds keep individual reports small. Database size grows with retained jobs and results. There is no retention policy in this implementation.
