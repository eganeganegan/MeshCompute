# 0019. Independent molecular dynamics ensembles over native jobs

**Status** Accepted

## Context

Molecular dynamics engines already parallelize tight integration and force evaluation within a host. A wide-area or consumer LAN scheduler can usefully parallelize trajectories and analysis. It must retain causal checkpoint and restart semantics for each trajectory.

## Decision

Keep experiment expansion, adaptive allocation, engine adapters, and analysis under `apps/md-ensemble`. Submit each trajectory and its coordinate analysis as distinct native Mesh jobs. Reuse artifact locality, resource admission, attempt fencing, and immutable result records. Give engine adapters stable installation, simulation, checkpoint compatibility, and analysis boundaries. Future architecture-specific adapters can advertise their executable, platform, GPU and resource constraints through existing task fields and return equivalent portable results.

A GROMACS checkpoint is a native state file plus the immutable prefix needed for complete analysis. Package that prefix with the engine-native run inputs and a manifest at each block boundary. Resume only with the same specification, platform, and engine identity. Use seeded coordinate restarts for exploratory adaptive branches and treat these branches as separate simulations.

## Alternatives

Ordinary tightly coupled MPI across consumer networking would make each timestep depend on network latency and peer availability. A raw checkpoint with no trajectory prefix would lose sampling observations when attempting recovery on another worker. Giving the runtime direct ownership of molecular conditions would couple its scheduler to force-field and engine semantics.

## Consequences

A slow or failed worker cannot stall the integration step of another replica. Epoch-level adaptive selection waits for accepted analyses and state allocation. Checkpoint bundles trade extra copying for complete trajectory prefixes and bounded recomputation. Thermodynamic exchange and weighted sampling require separate scientific contracts.
