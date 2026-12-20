# Architecture decision records

| Record | Status |
| --- | --- |
| [0001. Controller-owned state and a versioned RPC boundary](0001-controller-owned-state-and-rpc.md) | Accepted design |
| [0002. Explicit execution compatibility](0002-explicit-execution-compatibility.md) | Accepted design |
| [0003. Worker leases, attempt fencing, and native command retries](0003-native-job-leases.md) | Accepted |
| [0004. Persist resource reservations with assignments](0004-resource-reservations.md) | Accepted |
| [0005. Separate deterministic scheduling policy from orchestration](0005-policy-orchestration-boundary.md) | Accepted |
| [0006. Content-addressed artifacts and bounded worker caches](0006-content-addressed-artifacts.md) | Accepted |
| [0007. Attempt recovery and application checkpoints](0007-attempt-recovery-and-application-checkpoints.md) | Accepted |
| [0008. Versioned durable workflows and explicit reproducibility](0008-versioned-durable-workflows.md) | Accepted |
| [0009. Versioned execution backends and numerical implementation selection](0009-versioned-execution-backends.md) | Accepted |
| [0010. Lightweight online performance models and bounded exploration](0010-online-performance-modeling.md) | Accepted |
| [0011. Unprivileged telemetry and conservative energy/thermal placement](0011-energy-thermal-scheduling.md) | Accepted |
| [0012. Fixed groups and a separate collective transport](0012-fixed-groups-and-separate-collective-transport.md) | Accepted |
| [0013. Explicit distributed numerical partitions and precision](0013-distributed-numerical-partitions.md) | Accepted |
| [0014. Bounded runtime monitoring and optional operator interfaces](0014-bounded-runtime-monitoring.md) | Accepted |
| [0015. Shared client and language ABI](0015-shared-client-and-language-abi.md) | Accepted |
| [0016. Managed remote admission and explicit trusted pools](0016-managed-security-and-trusted-pools.md) | Accepted |
| [0017. Isolated local workflow attempts and committed outputs](0017-local-workflow-attempt-recovery.md) | Accepted |
| [0018. Distributed molecular screening as a native application](0018-distributed-screening-application.md) | Accepted |
| [0019. Independent molecular dynamics ensembles over native jobs](0019-independent-molecular-dynamics-ensembles.md) | Accepted |
| [0020. Standalone ML workloads and sample-weighted gradient reductions](0020-standalone-ml-and-weighted-collectives.md) | Accepted |
| [0021. Personal arrays use pinned native jobs](0021-personal-arrays.md) | Accepted |
| [0022. Exchange single-use invitations through a trusted file channel](0022-personal-pairing.md) | Accepted |

Use increasing numbers for new records. Keep earlier decisions as history and link to their replacements when superseded.
