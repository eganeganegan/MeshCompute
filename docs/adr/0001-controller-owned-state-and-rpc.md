# 0001. Controller-owned state and a versioned RPC boundary

**Status** Accepted for the initial networked milestones

## Context

Workers can differ in platform and performance, disconnect independently, and restart while work is in progress. Task placement and completion need a durable authority with consistent attempt identity.

## Decision

Use a single logical controller with SQLite as the initial authoritative store. Use Tokio and Tonic with a versioned Protobuf package between controller and workers. Workers initiate connections and will pull assignments subject to bounded local capacity. Record state transitions and accepted attempts transactionally. Assign lease and fencing rules before enabling automatic retry.

## Alternatives

Peer-to-peer task ownership would require coordination across consumer nodes and more complex recovery. An external database would add a service dependency before controller throughput and availability requirements are measured.

## Consequences

Initial deployments have one controller failure domain. Retain the database across restarts and measure write contention. Keep large artifact transfers outside control RPCs and introduce higher availability when its operational requirements are clear. The native runtime implements this control plane for independent subprocesses.
