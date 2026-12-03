# 0018. Distributed molecular screening as a native application

**Status** Accepted

## Context

Virtual screening requires scientific input preparation, reproducible search settings, per-ligand recovery, and architecture-specific native executables. Mesh already provides platform admission, artifact caching, reservations, idempotent submissions, and attempt fencing.

## Decision

Keep the AutoDock Vina worker, preparation, batching, and result aggregation under `apps/molecular-screening`. Install the version-matched Vina executable and a reviewed worker script independently on each platform. Supply only data artifacts at dispatch. Persist the scientific run contract, ligand identities, and batch submission keys in an application SQLite ledger. Use the existing Mesh CLI and task durability as the runtime boundary.

Use independent seeded Vina invocations within bounded batches. Reuse one content-addressed receptor across the pool and let the worker cache manage residency. Offer an explicit fixed-assignment comparison, per-worker adaptive batch sizing, and unrestricted admission within the configured pool for runtime locality placement. Aggregate the scores emitted by Vina.

## Alternatives

Invoking Vina's internal batch mode shares receptor initialization but makes per-ligand seed and retry isolation less explicit. A runtime-specific molecular backend would couple chemistry formats and preparation dependencies to worker admission. A workflow graph with one job per ligand captures provenance but does not give this application control over batch size.

## Consequences

The default workspace remains independent of chemistry tools. Worker installations and versions are auditable across macOS ARM64 and Linux x86-64. Preparing raw structures and comparing docked poses require optional operator-side chemistry packages. An external driver can resume from its ledger after interruption. A lost native batch may repeat work before the application sees a result.
