# Run independent files on a Mac and a Linux workstation

Use a trusted account on each machine. Every allowed program runs with that
account's permissions. Programs that interpret arbitrary code or accept shell
commands can grant equivalent access. Keep the pool private.

## Install on each host

From a trusted checkout on Apple Silicon or GNU/Linux x86-64 or arm64, use
Python 3.10+, OpenSSL, Rust 1.89+ and a C toolchain. From the repository root run

```sh
python3 tools/install.py --source
export PATH="$HOME/.local/bin:$PWD/examples/personal:$PATH"
command -v mesh-demo
```

This builds the locked release binaries and replaces `mesh` and `mesh-worker`
in `~/.local/bin`. The demo stays in the checkout. Use the PATH line in every
new terminal from the checkout. An alternative for existing releases is
`python3 tools/install.py /path/to/release /trusted/release_allowed_signers`.
Use OpenSSH with SSH signature support and a signer obtained independently as
described in [operations](operations.md). The installer checks the signed
SHA256SUMS, host triple, archive and build metadata. Both modes accept
`--bin DIR`. To remove, stop foreground processes and remove just the two
installed binaries. Preserve the private state and run directories until
you have backed up the results and revoked retired workers.

## Start the Mac

Use a new, absolute, private state directory outside the checkout if you
already have another pool. Set the same MESH_HOME in both Mac terminals.
Start with no existing MESH_CONTROLLER, token or TLS environment overrides.
For a single-machine demo omit --host and --grant. For LAN use substitute the
Mac DNS name reachable from Linux and the exact Linux path printed above.

```sh
export MESH_HOME="$HOME/.mesh-personal"
mesh init --host mac.local --allow "$(command -v mesh-demo)" \
  --grant /home/anthony/MeshCompute/examples/personal/mesh-demo --slots 2 --interactive
```

Keep this terminal open. The default host localhost binds loopback only.
A DNS host enables a managed mTLS listener on all IPv4 interfaces, TCP 50051.
Restrict this port to the trusted network. Use DNS, not an IP literal.
The local worker is named mac. Default concurrency is one, and --slots must
fit detected CPU capacity. Each array job requests one CPU. Use single-threaded
programs or limit internal threading yourself. No service or OS power change.

The interactive preset applies only to the local worker. New work pauses at
serious thermal pressure or 85 °C, at or below 25% battery away from AC, or
when required readings are unavailable or stale. Recovery requires readings
below serious and below 80 °C where available, plus AC or over 30% charge for
a battery pause, with a ten-second minimum interval. Running jobs keep their
leases. Inspect telemetry with `mesh nodes`. For machines lacking sensors
restart without --interactive and set a conservative --slots limit.

## Pair once

Exchange the three private files over authenticated SSH with already verified
host keys. Keep both directories private. Run these blocks in order within
ten minutes. Substitute the actual SSH destinations. The CLI never needs a
secret on the command line.

On the Mac in a second terminal after setting PATH and MESH_HOME as above

```sh
umask 077
mkdir -p "$HOME/.mesh-pair"
mesh invite "$HOME/.mesh-pair/ticket"
scp "$HOME/.mesh-pair/ticket" linux:mesh-ticket
```

On Linux with the checkout PATH

```sh
umask 077
mesh join "$HOME/mesh-ticket" "$HOME/mesh-request" --allow "$(command -v mesh-demo)"
scp "$HOME/mesh-request" mac:.mesh-pair/request
```

On the Mac

```sh
mesh invite --redeem "$HOME/.mesh-pair/request" "$HOME/.mesh-pair/reply"
scp "$HOME/.mesh-pair/reply" linux:mesh-reply
```

On Linux

```sh
mesh join "$HOME/mesh-reply" --name linux --slots 2
```

Remove the exchanged files from both hosts after checking registration.
Restart later with `mesh init --slots 2 --interactive` and `mesh join --slots 2`.
Reruns reuse identities and grants. The default state is ~/.mesh.
No command grants are inferred from PATH. Without --allow only /usr/bin/true
is permitted. To use another program, install it on both machines yourself,
repeat --allow for each local absolute path at initial setup and --grant for
different Linux paths. Use the same program basename in both PATHs.
For existing pools adjust the protected controller policy and worker execution
files per [security](design/security.md) and restart the workers. Do not use
wildcards. PATH discovery already checks python3, julia, gmx and gromacs.
Look under capabilities.hardware.programs for installed paths, allowed status
and explicit probe hashes. Versions stay unknown when no trusted metadata is
available. Discovery never runs a program to query its version.

The invitation pins the CA and host. The request sends a hash of the worker's
private token and identity. An exclusive lock serializes redemption. A consumed
ticket cannot be reused. If expired, use fresh filenames and a new invitation.
If interrupted before receiving a reply, reuse the worker state and transfer
the saved reply. If authorization was committed but the reply lost, remove that
worker principal from the policy before re-enrolling. Revoke by removing the
worker principal from the private pool/policy file using atomic replacement
(mode 0600). See [managed credentials](design/security.md) for rotation.
Plan renewal before 29 days for tokens and 30 days for leaf certificates.
The helper does not renew credentials automatically.

## Run and compare

In the second Mac terminal

```sh
mesh nodes
mesh optimize --dry-run --array examples/personal/inputs/*.dat -- mesh-demo '{input}'
mesh optimize --array examples/personal/inputs/*.dat -- mesh-demo '{input}'
mesh verify --reference mac --samples 20 --tolerance 0.001 --array examples/personal/inputs/*.dat -- mesh-demo '{input}'
mesh optimize --verified-only --reference mac --samples 20 --tolerance 0.001 --array examples/personal/inputs/*.dat -- mesh-demo '{input}'
```

The shell expands the list once. Quote individual paths containing spaces.
Every job gets its own input.dat. The printed mesh-results-* directory contains
numbered outputs and manifest.json mapping source paths, hashes, worker IDs,
job IDs, outcomes and elapsed time. Add --json for machine-readable output.
The example returns 1, 4, 9, 16, 25 and 36. To collect a file instead of
stdout add --output result.txt before --array and make the program write
result.txt in its working directory. Stdout over 64 KiB is rejected as incomplete.

Use --local NAME to identify another registered local worker. There is no
direct local execution fallback. The preview uses only existing observations.
A cold run tries up to four free workers at a time using actual inputs. Recent
successful timings for this command, input content set and worker fingerprint
expire after 24 hours. Each completion updates the estimate with 60% weight.
The planner models occupied slots with one runtime of delay, adds transfer cost
for cache misses (32 MiB/s and 5 ms if unknown), then assigns each file to the
earliest projected finish. The local plan wins if estimated savings fall below
10% or 100 ms. Estimates omit CLI overhead, initial upload and output collection.
For tiny jobs the CLI overhead can dominate. The controller independently
enforces the worker label, software requirements, leases and resource gates.

Verify repeats work. Use only deterministic programs without external side
effects. It samples distinct content hashes in sorted order, runs the reference
first and compares each worker directly to it. Default comparison is exact
bytes. --tolerance checks equal-length lists of whitespace-separated finite
numbers with an absolute bound on every difference. Empty, invalid or missing
results cannot pass. Example output with shortened worker identifiers

```text
Reference mac
Worker  completed  status  max deviation  example
mac@...    6/6 PASS 0 None
linux@...  6/6 PASS 0 None
```

A failed or incomplete check returns nonzero. Passing workers remain usable
with the same flags and input contents when the reference passed. Reports
live under MESH_HOME/checks. Restart workers after software changes, then
repeat verify. Command, output, sample count, tolerance, input digests, reference
and worker fingerprints must match. Interpreter, linked library and environment
changes may go undetected. Sample agreement cannot establish scientific
correctness or guarantee unsampled results.

## Recovery and checks

- Missing executable or denied command — check the exact absolute paths on
  both hosts, grant lists and PATH. For manually started workers use
  --probe-executables mesh-demo. A changed probed binary fails execution.
- A worker sleeping past its lease loses the attempt. The foreground driver
  can submit a new job to a remaining eligible worker. Default --attempts 2
  includes the first job. Use 1 for nonrepeatable work. A pinned job still
  queued after 30 seconds is cancelled and the driver tries another worker.
  Running processes are never migrated. Native side effects can repeat.
- Keep optimize running. If interrupted, inspect the saved IDs with
  `mesh inspect ID` and `mesh stdout ID` or `mesh artifact get DIGEST --output FILE`.
  Check outstanding jobs before rerunning only unfinished files. Automatic
  driver resume and checkpoint transfer between new job IDs are unsupported.
  Use `mesh submit --checkpoint` for application-aware checkpoint recovery.
- On the real pair check that both nodes register with distinct OS/architecture,
  run verify, then run a longer repeatable array and disconnect Linux mid-job.
  Check the lost and replacement IDs, reconnect and check the original result
  cannot overwrite the new one. Check battery/thermal admission using normal
  laptop use. No change of power settings is needed.

Local validation uses `cargo build --locked --workspace`, `python3 tools/test_personal.py`
and `python3 tools/test_lab.py` (requires free loopback port 50051).
The two-worker tests run on one host. Timing and telemetry fixtures are synthetic.
