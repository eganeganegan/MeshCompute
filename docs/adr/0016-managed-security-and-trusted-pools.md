# 0016. Managed remote admission and explicit trusted pools

**Status** Accepted

## Context

The native runtime exposed pool-wide execution with shared role tokens and server-only
TLS. Artifact hashes and resource accounting do not make hostile native code safe.
The review also found vulnerable runtime dependencies.

## Decision

Require remote mTLS and administrator-managed, expiring per-principal credentials.
Bind worker credentials to enrolled identities. Enforce observer/submitter/admin/worker
roles and independent controller/worker native command grants. Reload controller
policy off the executor, fail closed, and allow overlapping hashes for rotation.
Shared-token/plaintext development stays loopback-only.

Keep one trusted data domain per pool. Hostile users require separate pools/VMs until
ownership and sandbox dispatch are implemented together. Harden existing Linux
container and core Wasm library backends without claiming native wire integration.
Bound admission, queues and authoritative artifacts; never evict durable objects as
cache entries. Add offline backup/restore, upgrade guidance, fuzz/audit CI and
deterministic two-build release packaging with external SSH signing keys.

Update affected SQLite, Wasmtime, TLS, Python and UI dependencies. Minimum Rust
becomes 1.89 for patched bundled SQLite. Backend/C ABI, `mesh.v1` tags and schema v5
remain stable; remote deployment configuration deliberately becomes stricter.
Managed workers need recovery v1 and submissions need 16-byte idempotency IDs.

## Alternatives

Shared enrollment secrets permit holder impersonation. Tokens alone omit certificate
authentication. External PKI/enrollment and hot certificate revocation add services;
short certificates plus live token revocation are the initial contract. Containers
cannot themselves protect pool-wide artifacts and are not equivalent to VMs.

## Consequences

Deployers provision certificates, private policies and enrolled workers. Policy
errors deny service. Command grants do not sandbox interpreters. No tenant ACL,
zero-downtime upgrade or result-correctness guarantee is claimed. Hashing, private
policy reloads, admission counters and durable writes add work; no unmeasured
performance claim is made. The threat model and validation evidence describe gaps.
