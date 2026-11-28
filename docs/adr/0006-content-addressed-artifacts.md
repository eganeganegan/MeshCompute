# 0006. Content-addressed artifacts and bounded worker caches

**Status** Accepted

## Context

Scientific jobs repeatedly consume datasets larger than control-plane messages and often run on workers with materially different network links. Filesystem paths do not identify immutable content, retries may interrupt transfers, and archive-based staging introduces traversal and extraction risks.

## Decision

Identify immutable artifacts with a typed SHA-256 descriptor containing digest, byte size, and kind. Store object bytes outside SQLite in an atomic content-addressed layout. Transfer bounded chunks through a dedicated streaming service, resume from a durable partial offset, and verify the complete digest before publishing an object. Compression is selected per transfer; the initial dependency-free codecs are `none` and byte-run encoding (`rle`).

Use the same store implementation for the controller and bounded worker caches. Each store has one process owner. Worker caches report a bounded inventory, serialize same-digest writers, pin staged inputs, and evict the least recently used unpinned objects. Tasks declare digest-to-relative-path inputs and relative output paths. Workers use fresh mode-0700 working directories, reject absolute paths, traversal, symlinks, and special files, and represent directories as validated manifests.

Output descriptors, execution metadata, and a task-result manifest are accepted under the existing attempt fence. Artifact bytes never enter controller database transactions. Scheduling policy estimates non-local bytes, per-artifact latency, measured bandwidth, and bytes already in flight; cache-local inputs may outweigh higher compute performance.

## Alternatives

Path-addressed shared filesystems couple task identity to a mount layout and do not verify content. Packing directories into tar or zip files makes selective deduplication difficult and requires a security-sensitive extractor. Storing blobs in SQLite would contend with leases and result transactions. Peer-to-peer transfer can reduce controller traffic but requires an authorization, availability, and corruption model not yet established.

## Consequences

The controller carries all shared artifact traffic and defines the artifact trust boundary. SHA-256 verification adds a sequential read before publication. RLE can reduce traffic for repetitive data. Cache inventories are bounded snapshots and may be stale during placement. Directory manifests preserve paths, empty directories, and executable bits. Native tasks retain the worker account's filesystem permissions.
