# Runtime security and production review

## Scope and trust boundary

Assets are controller state, worker hosts, inputs/outputs, checkpoints, credentials
and availability. Networks, submitted bytes/paths and retry timing are untrusted.
Controller administrators, approved native submitters, worker administrators and
collective participants belong to **one trust domain**. An enrolled worker can lie
about results/capabilities; content hashes establish bytes, not honest computation.

The distributed `mesh.v1` task executes a native argument vector. Container and
Wasmtime library backends are not selected by setting a distributed task's resource
backend. Hostile users must not share a native pool: use separate controllers,
artifact stores, accounts, network segments and preferably VMs. RBAC does not create
per-user job/artifact ownership. This source review and testing is not independent
penetration testing or proof that vulnerabilities are absent.

## Threat model and findings

| Threat | Enforced protection | Remaining risk / deployment requirement |
| --- | --- | --- |
| Unauthorized workers | Remote mTLS, expiring individual tokens, enrolled persistent worker IDs, session/attempt fences. | Administrator approval is required in a private policy. Malicious enrolled workers can falsify results. |
| Unauthorized controllers | CA and hostname verification, independent HTTPS worker command policy. | Protect CA keys and configuration. A compromised authorized controller retains scheduling/input authority. |
| Malicious submissions | Submitter/admin role, controller and HTTPS worker executable grants including checkpoint resume commands, bounded argument/path validation. | Shells, interpreters, compilers, mutable executables and `*` grant arbitrary native code. Approved wrappers must validate arguments. |
| Arbitrary code execution | No anonymous submit endpoint; worker/artifact APIs do not grant operator execution. Restricted local Wasm/container backends. | Approved native code intentionally runs with worker-account authority. Same-UID processes can steal files/credentials. |
| Artifact tampering | SHA-256, exact sizes, atomic publication, verified transfers/checkpoints, fenced output acceptance, validated manifests. | Hashes do not authenticate publishers or prove correct computation. Protect store files/backups. Workload signing is not implemented. |
| Credential theft | Private identity/policy files, redacted token Debug, sensitive metadata, filtered child environment, hashed expiring policy credentials. | Native jobs can access same-UID files/process information. Use dedicated accounts, short credentials, restricted secret delivery, encrypted disks/backups and disabled core dumps. |
| Network interception | Required remote mTLS, hostname verification; collective remote planes already use mTLS and per-epoch capabilities. | Never publish loopback HTTP to untrusted networks through forwarding/proxies. CA membership is not a tenant identity. |
| Replay attacks | TLS records, mandatory managed submission IDs/conflict rejection, worker nonces, leases/execution IDs, ordered checkpoints, report receipts, collective epochs/sequences. | Retries are intentionally idempotent. Stolen live credentials can issue new requests until revocation/expiry. Already queued jobs are not canceled by credential revocation. |
| Resource exhaustion | Connection/stream/header/message limits, global/principal rates, deadlines, transfer permits, durable artifact quotas, queue bound, log bounds, worker duration policy, Wasm limits. | OS limits must bound RSS/processes, staging, SQLite/history, logs, disk/inodes and network. Application quotas are not volumetric DoS protection or fair scheduling. |
| Unsafe checkpoints | Relative paths, descriptor-based no-follow regular-file access, digest/format/platform/backend checks, ordered fenced publication. | A hash-valid file can exploit an application's parser, including pickle. Only load trusted, versioned formats; Mesh cannot make executable serialization safe. |
| Cross-user access | Roles deny worker operator calls, observer writes and non-admin mutations. Separate trust domains required. | Jobs, logs and artifacts are pool-wide. A digest is not an ACL; workers can access pool artifacts. No hostile-user confidentiality guarantee. |

The original material gaps were shared remote enrollment, server-only TLS, implicit
operator-wide execution, unbounded authoritative artifacts and vulnerable runtime
dependencies. This change hardens those paths. Multi-tenant ownership and sandbox
dispatch remain blockers for a public/hostile-user service.

## Managed authentication and enrollment

Issue CA-signed certificates with appropriate EKUs: serverAuth and advertised DNS
SAN for the controller, clientAuth for clients/workers. Prefer a separate client CA;
protect CA keys offline and restrict listener reachability. Tonic's
[`client_ca_root`](https://docs.rs/tonic/0.12.3/tonic/transport/struct.ServerTlsConfig.html)
requires certificate authentication; optional client authentication is not enabled.

Before enrollment, create a mode-0600 persistent worker identity and approve its
SHA-256 ID in the controller policy:

```sh
umask 077
openssl rand 32 > worker.identity
python3 -c 'import hashlib; print(hashlib.sha256(open("worker.identity","rb").read()).hexdigest())'
```

Generate one CSPRNG 32-byte hex token per principal. Store SHA-256 of its **lowercase
64 ASCII hex characters**, not decoded bytes. Clients present the original lowercase
token. Never put tokens in arguments, Git, URLs or task manifests. A mode-0600 policy
owned by the controller user follows this template; replace hash/identity placeholders
and `UNIX_SECONDS` before use:

```json
{"version":1,"principals":[
  {"id":"admin","role":"admin","token_sha256":["TOKEN_SHA256"],"expires_at":UNIX_SECONDS,"native_commands":[]},
  {"id":"scientist","role":"submitter","token_sha256":["TOKEN_SHA256"],"expires_at":UNIX_SECONDS,"native_commands":["/opt/mesh/bin/approved-solver"]},
  {"id":"monitor","role":"observer","token_sha256":["TOKEN_SHA256"],"expires_at":UNIX_SECONDS},
  {"id":"compute-01","role":"worker","token_sha256":["TOKEN_SHA256"],"expires_at":UNIX_SECONDS,"worker_id":"IDENTITY_SHA256"}
]}
```

Use short expiries appropriate to recovery procedures. At most 256 principals,
two token hashes per principal for rotation and 128 command grants are allowed.
Unknown fields/versions, duplicate IDs/hashes, weak permissions, final symlinks,
oversized files and malformed bindings fail closed. An empty command list denies
execution even for admins; `["*"]` explicitly permits arbitrary native commands.
Both initial and checkpoint resume executables must match trusted, administrator-owned
installed paths. Grants restrict dispatch, not the executable's behavior.

| Role | Permissions |
| --- | --- |
| observer | Features, worker/job/log/monitor inspection, artifact status/download/inventory. |
| submitter | Observer permissions, artifact upload, submission subject to command grants. |
| admin | Submitter permissions, cancellation, worker modes, retention configuration; execution still needs grants. |
| worker | Worker RPCs and artifact transfers/inventory, bound to one enrolled identity on identity-bearing calls; no operator RPCs. |

```sh
mesh controller start --listen 0.0.0.0:50051 --db /srv/mesh/mesh.db \
  --artifact-store /srv/mesh/artifacts --tls-cert server.pem --tls-key server.key \
  --client-ca client-ca.pem --security-policy /etc/mesh/security.json \
  --artifact-quota 64GiB --max-artifact-size 16GiB
export MESH_CONTROLLER=https://controller.example:50051 MESH_CA=server-ca.pem
export MESH_TLS_CERT=client.pem MESH_TLS_KEY=client.key
# Set MESH_OPERATOR_TOKEN privately for operators, MESH_WORKER_TOKEN for workers.
mesh worker start --identity worker.identity --execution-policy /etc/mesh/execution.json
```

Client identity environment variables apply to CLI, workers, Rust and language
clients without changing the C ABI. The independent private worker policy is loaded
at startup; changing it requires worker restart:

```json
{"native_commands":["/opt/mesh/bin/approved-solver"],"max_task_seconds":3600}
```

Grants are checked before staging. A local duration cap (1–86,400 seconds) applies
from acquisition through staging/execution/output handling despite lease renewal.
Loopback development without a policy trusts arbitrary native commands and defaults
to 24 hours. An HTTPS worker also requires a persistent `--identity`.

## Revocation, rotation and replay

Atomically replace the controller policy, preserving mode 0600. It is reread on the
blocking pool every second; an invalid/unreadable replacement denies all new RPCs
until valid configuration returns. Keep a recoverable prior configuration.

Rotate by adding a second hash to the same principal, waiting for reload, updating
and restarting affected clients/workers, then removing the old hash. Revoke by
removing a principal/hash or expiring it. Every RPC checks current policy, including
on established connections. In-flight transfers can finish; revoked workers lose
renewal and stop on their local lease/duration deadlines. Drain/cancel first for
planned changes. Revocation does not erase already submitted tasks.

Certificate renewal and CA replacement require controller/client restarts. Per-leaf
CRL/OCSP is not implemented; token revocation is the live worker admission control.
Use short-lived certificates as the other layer. TLS 0-RTT is not enabled. Submission
IDs and attempt fences protect mutation retries; a nonce cache would not cure theft
of a still-authorized bearer token. Jobs with retries can repeat external effects.

## Execution isolation contracts

| Mechanism | Contract |
| --- | --- |
| Distributed native | Fresh mode-0700 cwd for every task, documented environment allowlist, bounded log prefixes, group cleanup, leases/duration cap. Optional Linux cgroup v2 CPU/memory enforcement. Trusted code only; same-account filesystem/network access and group escape remain possible. |
| Local native backend | Private default cwd, explicit environment, supported memory rlimit, bounded output, cancellation/wall deadline with concurrent stdin pumping. No UID/filesystem/network boundary. |
| Linux container backend | Linux only; daemon probe, local exact SHA-256 image, no pulling/network, read-only root, UID/GID 65534, all capabilities dropped, no-new-privileges, PID/CPU/memory/swap limits, bounded noexec tmpfs, explicit validated mounts, forced daemon-side cleanup. |
| Wasmtime backend | Patched 36.x core Wasm, no host imports/WASI or filesystem/network/environment grants, memory/fuel/epoch interruption/output/wall limits. Untrusted precompiled engine caches are never deserialized by this API. |

Patch container hosts, use rootless/user namespaces and runtime seccomp/LSM defaults;
never grant daemon sockets, sensitive host paths or host devices. The embedding
caller controls mount grants and prepared artifacts and must be trusted. Containers
share a kernel; VMs provide a stronger boundary. See [Docker security](https://docs.docker.com/engine/security/)
and [run options](https://docs.docker.com/reference/cli/docker/container/run/).
macOS native processes do **not** provide isolation equivalent to hardened Linux
containers. Docker Desktop does not advertise a Linux-host backend here.

Wasm compilation remains synchronous outside a hard OS CPU/RSS sandbox: wall
interruption protects guest execution, not compiler work or engine vulnerabilities.
Use a constrained helper/VM for hostile modules. See [Wasmtime interruption](https://docs.wasmtime.dev/examples-interrupting-wasm.html).
Library backend support does not imply distributed sandbox dispatch.

## Protocol and capacity policy

There are at most 128 sockets including TLS handshakes, 16 HTTP/2 streams per
connection and 16 KiB header lists. A pre-decode interceptor authenticates tokens and allows 1,024 requests
per one-second fixed window across services/connections. Managed principals share
128 RPCs/window across their rotating tokens. Bounded state prevents unbounded
rate-limit maps. Fixed windows allow boundary bursts, not fairness; use firewall
connection/bandwidth limits. Idle/half-open sockets can consume admission capacity.

Request limits: operator 64 KiB, worker 256 KiB, artifact 1 MiB. Response limits:
operator 4 MiB, worker 16 MiB, artifact 1 MiB. Server handler deadline: 30 seconds.
Uploads also need chunk progress within 30 seconds and fit the handler deadline.
Download producers stop after 30 seconds of consumer backpressure. Eight global
artifact transfers bound blocking disk threads; inventories return at most 1,024
descriptors. Chunk decompression is bounded before writing.

Controller storage defaults to 64 GiB and 16 GiB/object, 100,000 committed entries
and 1,024 partial uploads. Completed plus partial bytes count together across
restarts; published artifacts are never silently evicted. Operators must address
quota failures. Worker caches retain separate LRU eviction. Partials become eligible
for cleanup after 24 hours. Database history, staging and metadata/lock inode costs
need filesystem/service quotas. At most 10,000 jobs may be queued/running/cancelling.

Protobuf framing, bounded JSON and typed enum/path validation replace executable
deserialization. Manifests are strict version 1, at most 16 MiB/100,000 members,
with traversal, duplicate/overlap and unknown fields rejected. Recovery above v1 is
rejected; managed workers require v1 and managed submissions 16-byte idempotency IDs.
Additive `mesh.v1` tags/backend ABI remain stable. Database schema stays v5; future
schemas fail instead of being guessed or downgraded.
