# Artifact storage, caching, and task staging

Artifacts use descriptors of the form `{ digest: "sha256:…", size, kind }`. Supported kinds are input, output, directory manifest, executable, workflow metadata, checkpoint, and task-result manifest. A path is only a task-local materialization target and is never part of artifact identity.

The controller stores immutable bytes under `--artifact-store` (default `mesh-artifacts`). Workers use `--cache-dir` and a bounded `--cache-capacity` (default 20 GiB). The default cache path depends on the worker name. Give workers with the same name on one host distinct cache paths. Each artifact store has one process owner and supports concurrent transfers within that process. Both stores use bounded buffers for hashing and copying. Writes become visible after size and SHA-256 verification and atomic publication. An interrupted download or upload can resume from its retained prefix.

Transfers cap decoded chunks at 256 KiB. Choose `--compression none` or `--compression rle` on artifact commands and `--artifact-compression` on the worker. RLE can reduce transfer size for repeated-value arrays and expand incompressible data. File contents are streamed, and directory manifest documents have a 16 MiB limit.

## Operator workflow

```sh
mesh artifact put dataset.bin
mesh artifact put input-directory --compression rle
mesh artifact status sha256:0123...
mesh artifact get sha256:0123... --output restored.bin
mesh artifact inventory

mesh submit \
  --input sha256:0123...=data/dataset.bin \
  --output results/summary.json \
  -- solver data/dataset.bin results/summary.json
```

`artifact put` returns the descriptor used by `--input`. Directory uploads first publish each regular file and then publish a sorted directory manifest with relative paths, empty directories, and executable bits. Symbolic links and special files are rejected. Upload scripts or platform-compatible binaries with `--kind executable` to stage them with execute permission. For example, stage an executable at `solver` and invoke `./solver`.

Workers stage declared inputs into a fresh private working directory and verify cache contents while copying. Input and output paths must consist only of normal relative components. Absolute paths, `.`, `..`, and overlapping targets are rejected. Directory manifests are materialized member by member. Output collection opens paths relative to the working directory and rejects symbolic links, hard-linked files, and special files. The worker uploads collected outputs, execution metrics, and a task-result manifest before reporting the fenced attempt. Output publication uses per-attempt scratch space, so administrator disk sizing must account for staged inputs and collected outputs in addition to the cache.

## Cache behavior and metrics

Worker caches serialize writers for a digest, permit concurrent readers, and pin task inputs throughout staging and execution. A cache evicts the least recently used unpinned objects to stay within capacity. Each worker has a separate partial-transfer budget equal to its configured cache capacity. Both stores remove inactive partials after 24 hours. Committed controller objects are retained indefinitely. Worker heartbeats report up to 1,024 recently accessed cached descriptors along with capacity, cache counters, and active download bytes.

The controller inventory counts encoded artifact payload bytes sent and received, excluding HTTP/2, TLS, and Protobuf framing. Execution metadata records staging latency and input cache hits and misses by attempt. Locality placement uses file and manifest member sizes, recent inventory, startup measurements of worker-to-controller bandwidth and latency, and bytes reserved by active downloads. A task's unique inputs must fit the selected worker's configured cache. The estimate uses a fixed compute baseline scaled by worker calibration when available.

## Failure handling

- A wrong chunk offset is rejected and the durable prefix remains resumable.
- A final digest mismatch resets the partial object and increments integrity failures.
- Concurrent downloads use independent readers; concurrent uploads converge on one locked object.
- Atomic rename prevents readers from observing incomplete objects.
- Missing declared outputs make the task report fail even if its process exits zero.
- Output and metadata publication remains fenced by worker session, job, and attempt.

The current trust model gives authenticated cluster roles access to the controller artifact store. Native commands run with the worker OS account's filesystem permissions. Use trusted workloads and dedicated worker accounts.
