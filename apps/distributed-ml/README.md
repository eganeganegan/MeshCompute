# Distributed optical-digits learning

This application uses Mesh native jobs for independent work and the Mesh Python binding for a separate CPU collective experiment. It runs on ARM64 macOS and x86-64 Linux. The optional Apple backends run independent trials and exchange NumPy weight artifacts with the CPU pipeline.

## Set up

Use Python 3.11 or 3.12, NumPy 2.1.3, and PyTorch 2.13.0 for the recorded experiment. Install the platform's PyTorch wheel. The Linux verification used the PyTorch CPU index. For MLX on Apple silicon install `mlx==0.32.5` with its Metal runtime. See the [PyTorch installation instructions](https://pytorch.org/get-started/locally/) and [MLX installation instructions](https://ml-explore.github.io/mlx/build/html/install.html).

```sh
cargo build --locked -p mesh
python3 -m venv /tmp/mesh-ml
/tmp/mesh-ml/bin/pip install numpy==2.1.3 torch==2.13.0 maturin
(
  cd bindings/python
  /tmp/mesh-ml/bin/maturin build --locked --profile dev \
    --interpreter /tmp/mesh-ml/bin/python --out /tmp/mesh-ml-wheel
)
/tmp/mesh-ml/bin/pip install /tmp/mesh-ml-wheel/meshcompute-*.whl
```

The independent pipeline does not import the Mesh Python binding. It talks to the runtime through the native `mesh` CLI.

## Run the independent pipeline

```sh
PY=/tmp/mesh-ml/bin/python
"$PY" apps/distributed-ml/pipeline.py fetch /tmp/optical-digits
"$PY" apps/distributed-ml/pipeline.py run /tmp/optical-digits \
  --policy local --parallel 4 --output /tmp/ml-local
```

The application verifies the public [UCI Optical Recognition of Handwritten Digits archive](https://archive.ics.uci.edu/dataset/80/optical+recognition+of+handwritten+digits). It holds out a seeded, stratified validation subset from the official training partition and keeps the original test partition for final inference. Workers transform shards into normalized pixel intensities and horizontal and vertical forward differences. Eight width and learning-rate trials use a common seed, and the top three on validation accuracy and cross-entropy vote with equally weighted class probabilities. The final report compares the selected single model and ensemble against the official test split.

For an existing Mesh pool, install `ml_worker.py` as `mesh-ml-worker` at the same absolute path on each trusted worker. A launcher can invoke a worker-local virtual environment. Run `mesh-ml-worker probe torch-cpu` before advertising the runner. On the Apple worker, run `mesh-ml-worker probe mlx` or `mesh-ml-worker probe torch-mps` before adding the corresponding worker label. Configure the controller and worker execution policies for the absolute launcher path, add a common label such as `ml`, and pass `--probe-executables mesh-ml-worker` to each worker. Cross-host deployments use the [managed mTLS and enrollment procedures](../../docs/operations.md). The optional Metal trial reserves a Metal device and uses the backend label.

```sh
"$PY" apps/distributed-ml/pipeline.py run /tmp/optical-digits \
  --mesh "$PWD/target/debug/mesh" --policy mesh --pool ml \
  --runner /opt/mesh/bin/mesh-ml-worker --output /tmp/ml-distributed
```

Use `--policy static --workers LABEL_A LABEL_B` for deterministic round-robin assignment by worker label. Use `--metal-trial mlx` or `--metal-trial torch-mps` for a separate accelerator trial. Jobs carry artifact digests and resource requirements. An interrupted driver can reuse its output directory with the exact same arguments and controller, then retrieve verified completed outputs. A terminal application failure is reported with its job ID in the ledger. Runtime retries are bounded and apply to worker errors.

## Verify and benchmark

```sh
"$PY" -m unittest discover -s apps/distributed-ml
"$PY" apps/distributed-ml/validate.py --dataset /tmp/optical-digits \
  --output /tmp/ml-loopback --conditions "local loopback"
```

The validation command provisions a temporary authenticated controller, two enrolled native workers, and independent mutual-TLS rank groups for the synchronous experiments. For two hosts, use identical committed source on both, install the Python binding and worker dependencies on both, and add `--remote`, `--remote-repo`, `--remote-mesh`, `--remote-python`, `--local-ip` and `--remote-ip`. The local controller listens on an ephemeral port. The rank group uses three consecutive ports starting at `--port`. The generated report records the source revision, binary and dataset hashes, environment, training curves, model agreement, timing and logical communication volume. See the [benchmark record](../../docs/benchmarks/distributed-ml.md) for the full LAN invocation.

The synchronous reference uses CPU PyTorch on every rank, a fixed example order and an explicit Mesh reduction. It implements one model and SGD optimizer. Rank processes are launched together outside the task scheduler. A group failure ends the experiment and requires launching a fresh group. GPU collectives, elastic membership, optimizer/checkpoint recovery, and cross-framework gradient exchange are outside this demo.
