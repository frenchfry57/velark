# Continuous integration

[`.github/workflows/ci.yml`](../.github/workflows/ci.yml) runs on every pull request and on every push to main.

| Check | Runner | Command |
| --- | --- | --- |
| fmt | Linux | `cargo fmt --check` |
| clippy | Linux | `cargo clippy --locked --all-targets -- -D warnings` |
| test | Linux, macOS, Windows | `cargo test --locked --all-targets` and `cargo test --locked --doc` |
| rustdoc | Linux | `cargo doc --locked --no-deps` with `RUSTDOCFLAGS="-D warnings"` |
| replay CSV matches docs | Linux | Compares `cargo run --locked --example replay` with the first `csv` block in [metrics.md](metrics.md) |
| minimum supported Rust version | Linux | `cargo test --locked --all-targets` with the `rust-version` from Cargo.toml |

## Toolchains

The minimum supported Rust version is 1.95. `ReassemblyBudget` uses `AtomicUsize::try_update`, which Rust 1.94 rejects as unstable. Raise `rust-version` in Cargo.toml when the code or a locked dependency needs a newer compiler.

The other checks use the current stable release. A new Rust release can add lints that fail an unchanged tree.

## Limits

The workflow gets a read-only repository token and uses no secrets. Its one third-party action, `actions/checkout`, is pinned to a commit. It caches nothing, so each job builds its dependencies again.

macOS and Windows run the tests only, on the runner images GitHub provides. The checks do not cover other targets, real networks or performance.
