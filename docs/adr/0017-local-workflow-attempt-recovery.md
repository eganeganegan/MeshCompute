# 0017. Isolated local workflow attempts and committed outputs

**Status** Accepted

## Context

The local DAG driver reused one working directory for each task. A process could fail after writing a declared output, and a later successful exit could publish that file. Reusing the directory after driver termination also allowed the interrupted child and the replacement attempt to write to the same paths. Two drivers could update the same state file.

## Decision

Hold an exclusive run-directory lock while driving a local workflow. Give each attempt a fresh workspace, including attempts started after driver failure. Copy declared inputs into that workspace and verify the staged bytes against the recorded digest and size before running a command. Downstream tasks and gathers resolve producer outputs through the committed run state. Complete version 1 records from earlier runs remain readable.

Use an application checkpoint when the retry or resubmission can verify its recorded bytes. Resubmission requires the same execution signature and a checkpoint recorded by a finished failed or cancelled task. Commands must publish consistent checkpoints themselves. The native driver cancels active Unix task process groups and joins its workers before releasing the run lock.

## Alternatives

Deleting only declared outputs from the previous workspace leaves failed attempts' inputs and scratch data in place. Cleaning and reusing the whole directory can race an earlier child after the driver is killed. A new state database would add a migration and would still need separate workspaces to isolate subprocesses.

## Consequences

A crash before result publication may cause re-execution. A hard-killed driver may leave subprocesses running in their earlier workspaces. Native commands still run with the user's privileges and must manage external side effects. Attempt directories grow with retries and resubmissions and remain available for diagnosis. Output locations are available in the run state. Controller workflow ownership and backend dispatch continue to follow the existing RPC and backend decisions.
