# Making a release

For the owner of the repository. Nothing here happens by itself: a push to `main` never publishes.

## Before

1. Give `CHANGELOG.md` the date: `## 0.1.0 (2027-01-31)`.
2. Check that the version is the same in three places of the root `Cargo.toml`: `[workspace.package]`
   and the four crates under `[workspace.dependencies]`. Run `cargo check` so that `Cargo.lock`
   follows.
3. Start **Release** by hand under Actions. It builds and tries everything, uploads nothing to
   anywhere else, and leaves the files at the bottom of the run.

## The libraries for C, C++, C# and Python

Push a tag with the version:

```sh
git tag v0.1.0 && git push origin v0.1.0
```

The same workflow then runs again and makes a **draft** of a release with the packages, their
`SHA256SUMS` and the section of the changelog. Only people who can write to the repository see it.
Read it and press *Publish release*. To give up instead, delete the draft and the tag.

## The crates

```sh
cargo login
cargo publish --workspace --locked
```

Cargo skips the crates with `publish = false` and uploads the others in the order in which they need
each other: `velark-sys`, `velark-direct`, `velark-native`, `velark-kit`. This needs Rust 1.90 or
later. **It cannot be undone**: a version can be yanked, but not deleted or replaced. Try it with
`--dry-run` first, as the workflow does.

If it stops halfway, run it again with `--exclude` for the crates that are already there.

## What is not released

| | Why |
| --- | --- |
| `velark` | The older library on QUIC. It has the name of the project but not its engine |
| `velark-c` | Comes as built libraries. From source: `cargo build --release -p velark-c` |
| `velark-portmap` | Never tried on a real router, and nothing uses it yet |
| `velark-compare`, `velark-interop`, `velark-probe` | Tools and tests |
