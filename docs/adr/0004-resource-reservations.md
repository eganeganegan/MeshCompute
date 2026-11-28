# 0004. Persist resource reservations with assignments

**Status** Accepted

## Context

Workers can run several jobs and advertise different devices, software, and limits. Jobs may be assigned while other processes are submitting or cancelling work. A controller restart or a lost acquisition response must preserve the same resource commitments.

## Decision

Compute eligibility from a typed worker capacity and the active reservations in the same SQLite transaction that assigns the job. Persist the reservation with the attempt. Replay assignments missing from the worker's acknowledged list before assigning additional jobs. Cancel specific attempts through the lease. Treat unexplained accelerator memory sharing conservatively and reserve each GPU or exclusive label for one assignment at a time.

Inventory and calibration are versioned reports beside typed scheduling fields. Admission uses the typed fields. A Linux worker may additionally enforce task CPU bandwidth and memory with cgroup v2. That enforcement is independent of controller accounting.

## Consequences

Resource use remains visible after controller restart. Active jobs consume resources until their leases expire or completion is accepted. Old workers retain one-slot execution for legacy jobs, and the CLI negotiates resource support before submitting a constrained task. Inventory is snapshot-based. Resource accounting is per worker and assumes capacity is partitioned appropriately across daemons on the same host.
