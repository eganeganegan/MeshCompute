# 0020. Standalone ML workloads and sample-weighted gradient reductions

Status: Accepted

## Context

Grid searches, independent model fits, and inference over dataset shards can finish at different times and reuse content-addressed data. Synchronous optimization needs an ordered group and a precise agreement on what each rank contributes. The current native scheduler uses individual job leases, and the collective transport uses fixed membership and group-wide failure.

## Decision

Keep the optical-digits demonstration in `apps/distributed-ml`. Use native jobs and portable NumPy artifacts for the independent pipeline. Scheduler labels narrow the application and accelerator compatibility requirements. Accelerator trials request a Metal reservation and use a backend that passed a worker-local probe. PyTorch and MLX independently train and export the same model shape for inference and ensembling.

Use a separate launcher and PyTorch CPU on all ranks for synchronous experiments. Every rank derives the same ordered global batch and verifies its training contract. Ranks partition the actual batch, accumulate sums over their microbatches, and reduce the gradient sums and observed example count. All ranks divide by that count once and apply one SGD update. A short final batch can leave ranks with zero local samples and those ranks still participate. The overlap experiment starts the output-layer bucket on a single communication thread while the input-layer gradient is computed. Both buckets finish before the update.

## Alternatives

Framework-managed distributed training gives production PyTorch users a mature integration with optimized devices and transports. The demonstration uses Mesh collectives directly so partition arithmetic, serialization and exposed communication time can be checked. Equal rank means are suitable only when local sample counts match. Constraining a global batch to equal partition sizes would exclude capacity-weighted splits and change treatment of the last batch.

## Consequences

The independent stages work with differently provisioned hosts and allow per-trial or per-shard retries. Artifact exchange preserves a small explicit model contract. The collective experiment uses CPU tensors and two ordered gradient buckets. It demonstrates the mathematics and direct peer transport, with scope limited to the reference network and optimizer. Framework-native synchronization, elastic training, and controller-managed gang placement remain separate design work.
