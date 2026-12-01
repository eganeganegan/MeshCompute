# Security policy

MeshCompute supports **one trusted compute pool per controller**. Native jobs run
with the worker account's filesystem and network authority, including on macOS.
Working directories, environment filters, process groups and reservations are not
security sandboxes. Use separate controllers and dedicated worker accounts/VMs for
users requiring isolation.

Remote listeners require mutual TLS and managed expiring, revocable credentials.
Worker enrollment binds credentials to persistent identities. Roles and explicit
command grants restrict execution and administration; HTTPS workers also require
local execution policies. Loopback development retains separate worker/operator
tokens. Never publish that plaintext listener to an untrusted network.

Read the [threat model](docs/design/security.md), [operations procedures](docs/operations.md),
and [review evidence and limitations](docs/validation/security.md). Local container
and Wasm backends have separate isolation contracts; distributed commands still run
natively. Multi-tenant security is not claimed.

## Reporting a vulnerability

Use the hosting repository's private vulnerability reporting feature when available.
Otherwise contact a maintainer privately before opening a public issue. Include the
version, platform, impact and smallest safe reproduction. Omit credentials and data.
