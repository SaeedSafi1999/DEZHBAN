# Contributing

Use stable Rust and the standard toolchain. The package permits zero third-party dependencies and forbids unsafe code. Test behavior through public entry points where possible. Use deterministic clock advancement and controlled polling for timed paths.

Run these from the package directory.

```sh
cargo fmt --all -- --check
cargo clippy --all-targets --all-features -- -D warnings
cargo test --all-features
cargo test --doc
cargo check --all-targets --all-features
cargo check --no-default-features
cargo build --release
cargo bench
cargo tree --all-features --target all
cargo package --allow-dirty
pwsh -File ci/check-dependencies.ps1
pwsh -File ci/check-features.ps1
```

The packaged workflow is configured for a repository whose root is this directory. When keeping the package in a larger repository, configure that repository's root workflow to invoke these commands from the package directory.
