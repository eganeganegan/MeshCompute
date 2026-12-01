# Request API v1

All C ABI requests start with UTF-8 JSON `{ "api_version": 1, "op": "..." }`.
Optional `deadline_ms` bounds the native request (default 600000, range
1–86400000). Bulk bytes are a separate span; never base64-encode tensor payloads.
Requests reject unknown fields. Replies add `api_version: 1`; clients must tolerate
additive reply fields. The canonical schemas are the strict serde definitions in
[`api.rs`](../crates/mesh-ffi/src/api.rs),
[`client.rs`](../crates/mesh-client/src/client.rs), and existing collective/numerical
types. The C interface is local, not a network listener.

`owner` is zero for global operations, a cluster handle for task/artifact/workflow
operations, a group for communication/array creation, and an array for numerical
operations. Handles in `other`, `rhs` and `masses` must belong to the same local
group. Metadata is limited to 16 MiB and the data span to 64 MiB. Existing numerical
limits (8 million elements, 4096 shards) also apply. Use streamed file artifacts
for larger application objects. JSON map data is finite and signed-i64 bounded.

| Operation | Request fields besides version/op/deadline | Reply / bulk data |
| --- | --- | --- |
| `version` | none | ABI/API/runtime versions and build platform |
| `echo` | none | copied input bytes (boundary benchmark) |
| `json_data` | none | validated canonical JSON in data |
| `connect` | `config: {endpoint, token?, ca?, rpc_timeout_ms?}` | owned `handle` |
| `features`, `workers` | none | negotiated features / all worker pages |
| `submit` | `task` | `job` with server ID/state/task |
| `submit_many` | `tasks` (up to 10000) | ordered `jobs`, each job or error |
| `job`, `cancel_job`, `logs` | `id` | job / logs metadata, stdout+stderr data |
| `wait_job` | `id`, `timeout_ms` | terminal job, or deadline error |
| `put`, `get` | `path`, `kind?` / `digest`, `path` | descriptor / downloaded path |
| `put_bytes`, `get_bytes` | `kind?` / `digest` | descriptor / data bytes |
| `workflow` | `request: {workflow, source_path, checkpoint, concurrency?, timeout_ms?}` | terminal status and per-node jobs |
| `group_join` | `config` (below) | owned handle, rank, size, capacities, backend |
| `group_close` | none | explicit collective close |
| `send` | `destination`, `tag`, `layout` | input canonical tensor bytes |
| `receive` | `source`, `tag` | `layouts` and tensor data |
| `collective` | `operation`, `layouts` | output `layouts` and concatenated tensors |
| `array_create` | `shape`, `precision`, `axis?`, `tile?`, `plan?` | owned array handle/plan/precision; input local bytes |
| `array_full` | `shape`, `precision`, `value`, `axis?` | owned array |
| `array_info`, `array_local`, `array_gather` | none | metadata / local partition bytes / global bytes |
| `array_repartition`, `array_cast` | `plan` / `precision` | new owned array |
| `array_map` | `operators` | new array; fixed Rust unary operations |
| `array_binary` | `other`, `operator` | new array (`add`, `subtract`, `multiply`, `divide`) |
| `array_axpby` | `other`, `alpha`, `beta` | new array |
| `array_reduce`, `array_norm` | `reduction` / `norm` | scalar `value` |
| `array_dot`, `array_matvec`, `array_matmul` | `other` | scalar / new array |
| `array_transpose`, `array_permute` | none / `axes` | new array |
| `cg`, `jacobi` | `rhs`, `config` | new solution array and `solver` report |
| `monte_carlo` | `samples`, `seed` | estimate and error report |
| `histogram` | `edges` | counts/report |
| `nbody` | `masses`, `g`, `softening` | new acceleration array |

Task fields: `argv`, optional `resources`, `platform`, `inputs`, `outputs`,
`max_attempts` (default 1), `retry_exit_codes`, `retry_worker_errors`, `request_id`
(32 hex characters). Resources: `cpus` (default 1), `memory_bytes`, `gpu_count`,
`gpu_memory_bytes`, `backend` (default native), `requires`, `labels`, `exclusive`.
Platform is `{os, arch}` using runtime names (`macos`/`linux`, `aarch64`/`x86_64`).
Inputs are `{artifact: descriptor, path, executable?}`; outputs `{path, kind?}`.
Artifact kinds and descriptors follow the existing artifact service. All paths
in task inputs/outputs are sandbox-relative; deployment executables/manifests are
explicit installed worker paths. Input/default put kind is `input`.

Group config: `manifest`, zero-based `rank`, 64-hex `token`, optional `capacity`,
`tuning`, `timeout_ms` (default 30000), `memory` (`host` or compiled/probed `metal`),
`tls: {ca, certificate, key, server_name?}` (file paths; name defaults
`mesh-collective`). A capacity is `{weight, memory_bytes, basis}`; absent capacity
runs the existing bounded CPU calibration. Group manifests and collective
operation variants follow [collectives](../docs/design/collectives.md). A tensor
layout is `{dtype: "f64", shape: [2,3]}`. Multiple tensors concatenate in layout
order. Every rank must call compatible operations in the same sequence.

`mesh_reply_v1.handle`, `.job_id` and `.job_state` provide lossless typed fields;
JSON metadata also contains them. `job_state` uses existing mesh.v1 enum values
(succeeded = 4). `handle` is zero for replies that create no owned resource.
Status/error numbers and ownership are defined in [mesh.h](../include/meshcompute/mesh.h).
