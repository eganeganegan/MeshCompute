# Workflow examples

These five examples use only Python 3's standard library and small checked-in inputs. Run them from the repository root after building `mesh-workflow`.

```sh
for workflow in examples/workflows/*.yaml; do
  cargo run --locked -p mesh-workflow -- validate "$workflow"
done

cargo run --locked -p mesh-workflow -- submit \
  examples/workflows/molecular-docking.yaml \
  --run-dir /tmp/mesh-docking --cache-dir /tmp/mesh-workflow-cache --max-parallel 4
```

Run the same submission command again. The attempt counts in `workflow-state.json` stay unchanged because the engine verifies and reuses the completed outputs. To demonstrate partial recovery, use `mesh-workflow inspect /tmp/mesh-docking` to locate one recorded output, remove that file, and submit again. The affected subgraph becomes eligible for recomputation. Find the current outputs through the recorded paths after resubmission.

The examples are computational demonstrations, not validated scientific models:

- `molecular-docking.yaml` scores three small coordinate vectors and ranks them;
- `monte-carlo-sweep.yaml` estimates pi with five deterministic seeds and summarizes the sweep;
- `image-batch-processing.yaml` applies two operations to two PGM images and emits a digest manifest;
- `distributed-integration.yaml` integrates x² over eight independent segments and reduces them;
- `dataset-preprocessing.yaml` filters three CSV datasets conditionally and gathers one prepared dataset.
