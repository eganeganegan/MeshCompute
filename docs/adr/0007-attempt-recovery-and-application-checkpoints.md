# 0007. Attempt recovery and application checkpoints

**Status** Accepted

## Context

A laptop can suspend, a connection can come back after an assignment is replayed, and controller or worker termination can interrupt an artifact upload. Some scientific applications can save and reopen a restart file.

## Decision

Keep worker liveness and execution leases separate for recovery-aware workers. Persist each assignment, reservation, lease deadline, and random execution ID together. Heartbeats extend leases for acknowledged attempts. A retried Acquire returns the same assignment and remaining lease time. A worker stops a process on local expiry, including wall-clock expiry across suspend. Worker drain state is separate from heartbeat health and persists across controller restarts.

Mesh may deliver and execute a job more than once. Accept a result only from its active worker session, attempt number, and execution ID. Persist a report receipt with the result or retry transition. An identical report from the original session acknowledges that transition again. Later attempts and conflicting reports cannot change an accepted terminal outcome. Uploads write immutable bytes before referenced artifacts are published in SQLite. Resume an interrupted transfer from its durable prefix and verify the full digest before publication.

Default to a single attempt. A larger budget authorizes retries on lease loss and local interruption. Require explicit policy for worker and transfer failures or designated nonzero exit codes. Persist the next eligible time using capped exponential backoff. Integrity failures and explicit cancellation are terminal. Restore live assignments after restarting the controller and expire their recorded deadlines before scheduling new work.

Treat checkpoints as application files published by atomic rename. Fence their publication by active execution lease and monotonically increasing generation. Retain the three most recent references per compatible platform and backend (per backend for portable files). Try them newest first and verify their bytes before invocation. Require explicit portability for cross-OS or cross-architecture use, and continue to apply the task's platform, executable, and resource constraints.

## Alternatives

Retrying every exit would repeat invalid or unsafe commands. Dropping every lease on controller restart would discard recoverable computation. Waiting for durable report acknowledgement before writing artifact bytes would let completed jobs reference partial uploads. Process snapshots would couple restart to kernel, architecture, executable, and device state.

## Consequences

Mesh fences result and checkpoint publication. Native commands can still repeat external side effects. Safe retries require applications to confine writes to attempt-local storage or make external effects idempotent. Hard process termination can leave descendants running outside controller supervision. Verified content may outlive its database reference when transfers finish before publication or checkpoint references rotate. Artifact verification adds sequential IO outside the database executor.

This supersedes the single-slot and session-only lease design in [ADR 0003](0003-native-job-leases.md) for recovery-aware workers. Older workers keep session-scoped leases for job types they support.
