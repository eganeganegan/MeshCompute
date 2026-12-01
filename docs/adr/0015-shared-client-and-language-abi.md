# 0015. Shared client and language ABI

Status: Accepted

## Context

Python, Julia and native scientific applications need the same authentication,
artifact transfer, task admission, failure and numerical contracts. Implementing a
scheduler or a DAG driver in every language would make those contracts diverge.
Remote language objects also cannot safely define executable worker deployments.

## Decision

Introduce `mesh-client`, called by the operator CLI and the language boundary, to
own authenticated RPCs, artifact transfers and a resumable distributed DAG driver.
Use existing `WorkflowPlan` expansion and controller task placement. Do not add a
second scheduler or change `mesh.v1` compatibility.

Expose asynchronous requests and owned byte buffers through a versioned C ABI
(`mesh-ffi`). Julia calls this ABI and C++ provides move-only RAII wrappers. An
optional PyO3 abi3 extension calls the same Rust engine; default workspace builds
need neither Python headers nor accelerator SDKs. JSON metadata and separate
canonical tensor bytes are the language boundary. Handles never expose Rust
pointers and belong to one process and loaded library instance.

Deploy Python installed modules and Julia entry-point scripts explicitly. Hash
approved code, environment lockfiles and, for Julia, the native library. Workers
validate these manifests before loading approved code. Never deserialize pickle,
dill, cloudpickle, arbitrary Julia objects or caller-provided source expressions.
Deployment provisioning remains an operator action.

## Alternatives

A separate implementation of the wire protocol in each language would remove a
native dependency but duplicate authentication, transfers and DAG recovery.
Python-only serialization would make deployment implicit and weaken the trust
boundary. An embedded interpreter in the scheduler would add lifecycle and
resource isolation responsibilities to the controller. None is required here.

## Consequences

The public package and ABI compatibility policies are explicit. Cross-language
integration tests exercise real workers, messages and numerical arrays. C callers
must follow span and ownership rules. Loaded libraries have process lifetime;
applications use process spawning rather than inheriting handles across fork.
The resumable DAG driver requires a live client or an explicit resume; controller
workflow ownership and automatic gang reservation remain future work. These
limitations are surfaced as errors or documented constraints, not hidden fallbacks.
