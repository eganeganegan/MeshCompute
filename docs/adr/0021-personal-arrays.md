# 0021. Personal arrays use pinned native jobs

Accepted for small trusted pools.

Independent files can have identical basenames and workers can have different install
paths. A simulated assignment or a platform constraint cannot identify the worker
that passed a sample check. Explicit executable probes therefore advertise an
opaque resource label derived from worker ID, platform, path and SHA-256. The
existing reservation check enforces the label. Workers recheck probed content
before staging. This assumes trusted hosts and stable software during execution.

The foreground driver expands a bounded window of single-attempt native jobs,
using the same authenticated CLI, artifact service and durable job state as submit.
A loss can require a different path and label, so a retry is a new job linked in
the local manifest. The controller fences each attempt. No schema or wire change.
The driver requires Python 3 and incurs process and polling overhead. For very
short jobs batch more work into each file. A controller-owned array would add
durable coordination and migration requirements outside this personal workflow.
