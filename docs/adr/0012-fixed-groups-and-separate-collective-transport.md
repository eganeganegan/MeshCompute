# 0012. Fixed groups and a separate collective transport

**Status** Accepted

## Context

Independent task leases and DAG dependencies cannot define message matching or
partial failure of coordinated numerical workers. Routing collective payloads
through the controller would couple bandwidth to durable task orchestration.
Cross-architecture and accelerator buffers require a portable numerical format.

## Decision

Add `mesh-collective` with a working library and native process entry point.
An operator/launcher admits an immutable ordered manifest of worker sessions,
unique attempt epoch, topology domains and endpoints. Ranks are manifest indices;
communicators use explicit full-group context IDs. Atomic scheduler gang admission
is outside this communication change and remains a future orchestration concern.

Use a dedicated ephemeral rank-zero control service for descriptor agreement,
completion, close and abort. Use independently authenticated, bounded direct peer
TCP/TLS data connections for typed tensors. Existing controller/worker Protobuf
compatibility is unchanged. LAN traffic requires mutual TLS. A group capability
and manifest digest fence connections to the intended trusted job attempt.

Implement explicit finite deadlines and cancellation with whole-epoch abort.
Never silently retry a partial reduction or shrink membership. Group recovery
requires a consistent application restart under a new epoch. Serialize collective
ordering across communicators while allowing independently matched asynchronous
point to point traffic. Use canonical little-endian dense tensors and explicit
host/device staging. Implement CPU reference algorithms first, and benchmark
optimizations without assuming they outperform MPI or claiming GPU zero copy.

## Alternatives

Controller-relayed payloads would introduce an unrelated bandwidth bottleneck.
MPI-only integration would delegate failure and dtype contracts and impose a
runtime dependency on every worker. Dynamic membership or transparent recovery
needs a stronger application consistency protocol before it is safe. GPU-direct
transports require supported hardware and demonstrated driver/network integration.

## Consequences

Default builds stay independent of accelerator SDKs and installed MPI. All eight
collectives have real process callers and failure tests. Full mesh is limited to
64 ranks and costs quadratic sockets. The rank-zero service is a failure domain.
All ranks must be launchable concurrently; launchers provision credentials,
trusted domains and ports. Mutable groups, subgroup splitting, custom reduction
functions, shared-memory fast paths and controller gang reservation are unsupported.
See the [communication contract](../design/collectives.md) and
[measurement guide](../benchmarks/collectives/README.md).
