# 0003. Worker leases, attempt fencing, and native command retries

**Status** Superseded for recovery-aware workers by [ADR 0007](0007-attempt-recovery-and-application-checkpoints.md)

## Context

A worker can finish a command while it is disconnected or lose the reply to an assignment or report. Repeating a native command can repeat its external effects.

## Decision

Track a live session for each key-derived worker identity. Allow one active assignment per worker. Assign the job and increment its attempt in one SQLite transaction. Use the worker ID, active session, and attempt number to accept a result. A repeated acquisition returns the same active assignment. A repeated report with the same result and logs acknowledges the original report.

Queue and result storage are durable. A worker renews its lease with heartbeats and stops its local subprocess group on cancellation or lease deadline. If the controller observes expiry, mark a running job lost by default. Enable bounded retry on worker loss only through an explicit attempt limit above one. An expired cancelling assignment becomes cancelled.

## Alternatives

Always retry on lease expiration would be convenient for pure computations. It risks silently repeating side effects for arbitrary native commands. Always fail would prevent an operator from choosing to retry known idempotent work.

## Consequences

A lost assignment may have run or produced side effects. An explicitly retried job can execute more than once. The controller accepts one final report per job. Cancellation tracks controller intent and accepted reports rather than proving what a disconnected host did.
