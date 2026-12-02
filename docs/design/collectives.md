# Coordinated worker communication, version 1

`mesh-collective` is an SDK-independent Rust library and a native executable for
fixed groups of computational processes. Independent task dispatch and DAG
execution keep their existing wire compatibility. A native task can run a
preinstalled wrapper that loads its local group credentials and executes
`mesh-collective MANIFEST.json RANK PLAN.json`. The native runtime clears most
environment variables, so the wrapper must explicitly load the group token and
TLS paths; setting them on the worker daemon alone does not pass them to tasks.
The benchmark launchers also run the executable directly, including over SSH.

Group creation is explicit admission, not automatic gang scheduling: the launcher
must reserve sufficient worker concurrency and reachable ports, distribute one
identical manifest, and launch every rank. The existing controller does not yet
atomically reserve a whole group or bind it to task leases. A worker process being
killed or losing its native lease disconnects its collective connections and
aborts the group. An application can embed the library in its own computational
process instead of using the benchmark executable.

## Membership and communicators

A schema-v1 `Group` contains an ID, fresh attempt epoch, separate control endpoint,
and ordered members. Every member declares a unique worker ID, running session,
peer endpoint, locality domain and architecture. The vector index is its rank.
`rank(worker_id, session)` rejects stale/unlisted sessions. SHA-256 of the complete
validated manifest is checked on every connection, along with a fresh 256-bit
job capability. The capability is supplied separately through `MESH_GROUP_TOKEN`;
never put it into logs, manifests, command arguments or source control.

Membership is immutable for an epoch. Each rank opens its data listener before
joining the control service hosted in the rank-zero process. The group is usable
only after every rank has joined, connected its bulk peers, and passed an initial
barrier. There are at most 64 ranks. New membership or recovery requires a new
epoch and token and all-new connections. Operator supplied domains represent
physical hosts or network locality; architecture is informational and never
inferred to mean locality or device availability.

`WorkerGroup::communicator(context_id)` gives the entire group a message matching
context. All `u64` contexts and user tags are available. A sender is always a
specific rank: wildcard matching is unsupported. Matching includes authenticated
peer connection, context, user/collective namespace, collective sequence and tag.
Repeated messages with the same key are received FIFO. Different tags or contexts
can be received concurrently without head-of-line blocking. Self messages are
rejected; collectives handle local contributions directly.

An embedding launcher can keep its chosen endpoints reserved and call
`WorkerGroup::join_with_listeners` with `BoundListeners`. The data socket must
match that rank's admitted address, and rank zero alone supplies a control socket
matching the manifest. The standard join and this entry point share token, TLS,
session, compatibility and bounded admission checks. This avoids the race between
probing an unused port and binding it again after another connection claims it.

## Separate control and bulk planes

```mermaid
flowchart LR
    Launcher["Launcher: fixed manifest and credentials"] --> A
    Launcher --> B
    subgraph RankZero["Rank-zero process"]
        A["Computational rank 0"]
        C["Dedicated group control service"]
    end
    B["Computational rank 1"]
    A -->|"Admission, agreement, abort"| C
    B -->|"Admission, agreement, abort via TLS"| C
    A <-->|"Bulk tensors over direct peer TLS"| B
```

The dedicated control connection carries only group admission, operation
agreement, completion, close and abort. Rank zero checks that every rank enters
the same context, operation, root, algorithm, reduction and tensor layout at each
sequence. It releases an operation only after all descriptors match. The final
completion agreement means no rank publishes a successful collective before all
participants have reported local success. A transport failure after successful
completion does not revoke an already returned result.

Bulk tensors travel on direct full-mesh TCP connections, never through controller
Tonic RPCs, SQLite, the artifact store, or control sockets. Full mesh costs
O(P²) sockets; algorithms choose which peers actually transfer bytes. No RDMA,
shared-memory fast path, compression or automatic algorithm tuning is advertised.

Remote connections require mutual TLS with a configured CA, certificate, private
key and DNS server name (default `mesh-collective`). All certificates must cover
that name and allow client/server authentication. A private group capability adds
job admission within that CA trust domain. Certificates authorize trusted group
processes; they are not individually mapped to controller worker identities.
Participants and launchers inside a job are trusted, not mutually hostile tenants.
Plain TCP is allowed only when **every** advertised endpoint is loopback. A group
cannot silently downgrade a LAN connection to plaintext.

Control frames are bounded to 16 KiB. Data frames are bounded to a 64 MiB tensor
plus framing. Each process has a shared 128 MiB inbound byte budget, acquired
before allocating frames, and at most 256 unmatched messages. Excess unmatched
messages abort instead of accumulating without limit. Full mailboxes exert TCP
backpressure; a deadline breaks dependency cycles. Received tensors, collective
intermediates, caller buffers and concurrent outbound encodings require additional
memory; the inbound budget is not a whole-process memory limit. Aggregate
contributions (P blocks) for scatter, gather, all-gather, all-to-all,
reduce and all-reduce are limited to 64 MiB. Reduction inputs therefore have a
64 MiB/P per-rank bound, keeping out-of-order contribution frames below the
inbound budget even when a rank waits for a particular source. Broadcast has a
single 64 MiB source block. Limits are validated before operation agreement.

## Portable buffers and staging

Dense contiguous tensors support signed/unsigned 8/16/32/64-bit integers and IEEE
binary32/binary64 floats. A tensor has explicit dtype and up to 16 `u64` shape
dimensions; rank-zero shape means a scalar, and zero extents are allowed. Checked
arithmetic validates shape product and byte length before acceptance. Strides,
sparse tensors, strings, complex values, bools and user-defined datatypes are
unsupported.

Wire version 1 uses a big-endian frame length and routing integers, a bounded
JSON layout header, and raw little-endian numeric payload, without native struct
padding or device addresses. `Tensor::new` and `export` take an explicit byte
order; native big-endian applications must convert at the boundary. ARM64/x86-64
payloads do not depend on pointer width, alignment or a Rust serialization ABI.

Host memory is a validated owned `Tensor`. Accelerator memory stays in an owned
`DeviceStaging` adapter. Its download must wait for producer work and return host
tensor bytes; upload must finish before returning. `all_reduce_device` stages on
Tokio's blocking pool, performs a host collective, then uploads the result.
Backend failures abort the group. Device upload follows host collective
completion; an upload failure aborts subsequent work and does not revoke an
already returned host result. Applications needing confirmation after uploads
must finish with a barrier or close on every rank. A timed-out blocking GPU command can continue
in the background; its result is discarded and the group cannot be reused.

The optional macOS `metal` feature probes a real device and implements private
Metal buffer ↔ shared staging buffer blits with completed command-buffer checks.
The adapter can allocate from a host tensor or adopt a completed producer buffer;
callers must finish external kernel work and prevent concurrent queue access.
It converts native device bytes at the host boundary. Default builds have no GPU
SDK dependency. CUDA, HIP, OpenCL and device-direct networking have no implemented
adapters; requesting them fails explicitly. This is copied GPU staging, with no
zero-copy GPU networking claim.

## Asynchrony and failure contract

`send`, `receive` and `execute` are asynchronous futures. Send success means the
frame was written into the local transport, not acknowledged by the remote
application. The send buffer is borrowed until completion; receive returns an
owned tensor. Exact-source receives and full-duplex send/receive can progress
concurrently. Applications must receive traffic before exhausting bounded queues.

CPU computation and encoding are cooperative: cancellation is observed at async
suspension points, so synchronous work can delay observation of an expired timer.
Every public operation accepts a finite `Options` deadline and a clonable
`Cancellation`. The timeout includes local mutex admission, control agreement,
transfers and collective completion. Cancel, deadline, invalid operation,
disconnect, framing error, device error, mailbox overflow or dropping a polled
unfinished future permanently aborts the local group. A separate control monitor
propagates that abort to all participants; readers also detect peer EOFs. A
network partition that prevents abort delivery still ends each healthy caller
at its own deadline. An idle group has no operation deadline until work starts.
There is no infinite healthy wait inside a public communication operation.

Abort is fail-stop for the whole epoch. Results from an incomplete collective
must be discarded. There is no automatic retry, shrinking membership, replay,
partial rank-set reduction, or transparent reduction recomputation. The application restarts
all ranks from a consistent checkpoint under a new manifest epoch. Independent
per-rank task retries must not be used as collective recovery; a launcher must
re-create the whole group. Rank-zero failure loses the ephemeral group control service; it never changes the durable
independent-task controller's state. Dropping the final local group handle aborts;
call `WorkerGroup::close` on **every** rank for graceful collective shutdown.

Collectives are serialized per group process, including across communicator
contexts. All ranks must submit them in the same order. Concurrent collectives
with different order are rejected rather than guessed or reordered. Point to
point traffic can overlap collectives because its namespace is separate. An
operation can fail locally before descriptor agreement; the abort monitor then
wakes peers already waiting at agreement. Deadlines are local monotonic durations,
not synchronized wall-clock timestamps.

## Operations and algorithms

Each non-barrier rank supplies a typed tensor, including receive templates for
broadcast and non-root scatter ranks. Templates establish compatible shape and
dtype during agreement; their bytes are ignored. Scatter root and all-to-all
ranks supply one same-layout block per destination. Gather/all-gather return
rank-ordered block vectors; gather/reduce return an empty vector on non-roots.
All-to-all returns source-ordered blocks. Root rank can be any group member.
Variable-count operations and in-place/overlapping buffers are unsupported.

| Operation | Algorithms |
| --- | --- |
| Broadcast | Linear fan-out, binomial tree, hierarchy |
| Scatter / gather | Correctness-first direct root transfers |
| All-gather | Linear gather/fan-out, ring, recursive doubling |
| Reduce | Rank-ordered linear, binomial tree, hierarchy |
| All-reduce | Linear reduce/broadcast, tree reduce/broadcast, reduce-scatter + all-gather ring, recursive doubling, hierarchy |
| Barrier | Separate control-plane begin/completion agreement |
| All-to-all | Pairwise phased full-duplex exchange |

Tree paths support arbitrary group sizes and root-relative rank ordering.
Recursive doubling is explicitly restricted to power-of-two groups; unsupported
sizes fail rather than silently choosing another algorithm. Ring all-reduce
partitions by element count, including unequal and empty chunks, so tensors
smaller than the group remain valid. Hierarchy reduces within each domain, reduces
among domain leaders, then distributes across leaders and within domains; its
broadcast similarly crosses leaders before local fan-out. Local transfers still
use TCP. This reduces inter-domain traffic but does not claim shared-memory or
NIC-topology discovery. The [MPICH collective algorithms paper](https://web.cels.anl.gov/~thakur/papers/mpi-coll.pdf)
and [Open MPI algorithm documentation](https://docs.open-mpi.org/en/v5.0.x/tuning-apps/coll-tuned.html)
provide the algorithm background and comparison vocabulary.

## Numerical behavior

SUM, PRODUCT, MIN and MAX are elementwise operations. Integer sums and products
wrap modulo 2^width, including signed two's-complement representations, in both
debug and release builds. Float arithmetic uses the declared precision with no
compensation or widening; overflow and infinities follow IEEE arithmetic. A NaN
in either operand propagates to a canonical Rust NaN at each combine. MIN of
signed zeros gives -0, MAX gives +0. Untouched single-rank inputs preserve their
original bit patterns.

Linear reduce folds contributions in ascending rank order independent of root.
Tree order is root-relative, ring order varies by chunk, recursive doubling uses
rank-ordered partners, and hierarchy depends on domain membership. Floating sums
and products can differ across algorithms, topology and group sizes; bitwise
reproducibility across algorithms is unsupported. Applications must specify
numerical tolerances. This is also an explicit consideration for
[MPI reductions](https://docs.open-mpi.org/en/v5.0.5/man-openmpi/man3/MPI_Reduce_init.3.html).
Tests cover exact small-integer-valued floats, every portable scalar type,
overflow, NaNs, infinities and signed zero; these do not prove universal numerical
stability.

Build, process validation, reproducible benchmark commands and measured platform
coverage are in the [collective benchmark guide](../benchmarks/collectives/README.md).
