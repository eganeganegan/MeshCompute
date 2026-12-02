# Runtime operations

Use the [trusted-pool deployment requirements](design/security.md). State, policies
and keys belong in owner-only directories on local filesystems. Set `umask 077`,
disable core dumps, bound service memory/processes/disk/inodes and restrict logs.
Alert on storage use, rejected requests, failed policy reloads, expiring credentials
and offline workers. Startup validates options, policies, versions, TLS combinations
and quotas. Maintenance is offline; no new maintenance RPC is exposed.

## Migration, backup, restore and upgrades

SQLite migrations v1–v5 use an immediate transaction, FULL synchronous WAL and state
validation. Future schemas fail startup. Back up **before** upgrade; opening a
database with the controller can migrate it. There is no in-place downgrade.

1. Stop submissions and drain workers (`mesh worker drain ID`). Finish or deliberately
   cancel work, then SIGTERM workers and controller. Controller shutdown grants RPCs
   three seconds; lease/restart rules still apply. HA/zero-downtime upgrades are unsupported.
2. Run offline validation and backup. Both acquire database/store-owner locks and
   refuse an active runtime. Backup uses SQLite's backup API, includes committed WAL
   data without migrating the source, and copies committed objects/metadata. It
   excludes caches, workdirs, partials and credentials. Destinations must not exist.

   ```sh
   mesh maintenance check --db /srv/mesh/mesh.db --artifact-store /srv/mesh/artifacts
   mesh maintenance backup --db /srv/mesh/mesh.db --artifact-store /srv/mesh/artifacts \
     --output /backups/mesh-before-upgrade
   mesh maintenance restore --backup /backups/mesh-before-upgrade \
     --output /srv/mesh-restored
   ```

3. Drill restore into a new directory. Restore checks relative paths, inventories,
   hashes, regular files, SQLite integrity/schema and rejects links/special files,
   missing/unlisted/corrupt files and existing destinations. It syncs then publishes
   by directory rename. Start with `--db /srv/mesh-restored/mesh.db --artifact-store
   /srv/mesh-restored/artifacts`. Backups are not authenticated/encrypted by these
   commands: protect/encrypt/sign them externally and keep an off-host copy. Never
   restore an untrusted user's backup.
4. Install reviewed new binaries; first start the controller against a restored
   copy, check authenticated features/monitoring, then start enrolled workers and
   restore their modes. Run a known workload. To roll back, stop everything and use
   the old binary with the **pre-upgrade** backup, accepting subsequent work loss.
   Never share directories between controllers or copy a live `.db` alone.

Back up credentials separately through secret management; rotate after suspected
compromise. Restored leases may expire/retry tasks. External effects are not atomic
with the runtime. Measure restore time on the actual deployment; no RTO is promised.

## Dependency and release gate

```sh
cargo install cargo-audit --version 0.23.0 --locked
cargo audit --deny unsound
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked --workspace
cargo build --locked --workspace
```

Security CI audits dependencies and runs bounded fuzzing. Normal CI covers macOS,
Linux x86-64/ARM64, Rust 1.89, optional interfaces and installed bindings. Never
ignore vulnerabilities or weaken checks. Maintenance advisories for transitive
`paste`, `rustls-pemfile`, `unsafe-libyaml` remain tracked in the review evidence.
Re-audit as advisories change; keep accelerator SDKs optional.

`tools/release.py` builds network-runtime binaries (`mesh`, `mesh-worker`) from a
clean committed revision with Rust 1.98.0, frozen dependencies, explicit host target,
fixed source timestamp and remapped paths. It builds in **two separate directories**
and refuses differing bytes. Source archives reject unsafe members and tracked
`AGENTS.md`/`ROADMAP.md`. Python with the tarfile data filter (3.11.9+ or 3.12+) and a C toolchain are required; prime the locked
dependency cache first (`cargo vendor --locked` can support offline builds).
Record OS/compiler/linker/image: same-host agreement is not cross-host reproducibility.

```sh
rustup toolchain install 1.98.0 --profile minimal
python3 tools/release.py --output /tmp/mesh-release --signing-key /secure/release_ed25519
```

Provision signing keys separately. The script signs `SHA256SUMS` with SSH namespace
`meshcompute-releases`, covering the tarball checksum. Distribute its allowed-signers
file/public key through an independent trusted channel. Before installation:

```sh
ssh-keygen -Y verify -f /trusted/release_allowed_signers -I mesh-release \
  -n meshcompute-releases -s SHA256SUMS.sig < SHA256SUMS
shasum -a 256 -c SHA256SUMS
```

`--unsigned-development` is only for local verification. Checksums do not authenticate
publishers. No production key is generated/stored here and no release is automatically
published. Release signatures do not sign submitted workloads. Apple code signing
and notarization require a separate provisioned distribution pipeline.
