# Workflow DAG verification and benchmark

Measured November 28, 2026, at revision `ffc768d12b6ef38efcb4eacd2096cb48a2eacd4d`. Linux Mint reported kernel `7.0.0-43-generic` on x86-64. The host had an AMD Ryzen 7 8845HS, 16 logical CPUs, 13 GiB of usable RAM, and ext4 storage. AC power was online. The host was shared and reported 2.2 GiB of available RAM and 7.5 GiB of swap in use during the session. Rust was `1.100.1 (20ddd0171 2026-11-25)` with LLVM `23.1.5`, and Cargo was `1.100.1 (3acc79c0c 2026-11-05)`.

## Verification

All four locked workspace checks passed on Linux Mint, including 53 tests. The separately invoked shared-artifact benchmark remained ignored by the regular suite. Cargo emitted the existing unused manifest dependency warning for `mesh-scheduler`'s `serde_json`.

```sh
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked --workspace
cargo build --locked --workspace
```

The release CLI validated, visualized, ran, and inspected each of the five workflows with four concurrent native tasks and Python 3.12.3. The checks verified the top-ranked fixture ligand, Monte Carlo summary, four-image manifest, prepared CSV row count, and an integral within `1e-8` of `1/3`. After moving the reducer's output aside and resubmitting into the same directory, the reducer reproduced the output byte-for-byte and all eight segment records were identical.

## Measurements

Run each benchmark command three times after building once. The scheduler timer includes construction and traversal of the production ready queue. The execution timer includes eight-way native process launch and polling, logs, provenance, and durable state writes. Each subprocess runs the version command. No trial transfers artifacts over a network.

```sh
cargo build --locked --release -p mesh-workflow
./target/release/mesh-workflow benchmark --tasks 10000 --width 100
./target/release/mesh-workflow benchmark --tasks 100000 --width 1000
./target/release/mesh-workflow benchmark --tasks 80 --width 8 --execute
```

Times are three-sample medians with the observed minimum and maximum in parentheses.

| Tasks | Width | Edges | Validation and expansion (ms) | Dependency scheduling (ms) | Native execution (ms) |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 10,000 | 100 | 9,900 | 87.0 (82.3–87.6) | 16.2 (15.6–16.2) | — |
| 100,000 | 1,000 | 99,000 | 957.0 (945.3–976.7) | 216.5 (209.2–218.3) | — |
| 80 | 8 | 72 | 0.427 (0.360–0.488) | 0.044 (0.039–0.051) | 1,894 (1,723–1,970) |
