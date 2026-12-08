# Publish dezhban to crates.io

Run these commands from the directory containing `Cargo.toml`. On the Windows development machine, the installed GNU toolchain can be selected with `cargo +stable-x86_64-pc-windows-gnu` if the default MSVC linker is unavailable.

## Verify the release

```sh
cargo fmt --all -- --check
cargo clippy --locked --all-targets --all-features -- -D warnings
cargo test --locked --all-features
cargo doc --locked --all-features --no-deps
cargo package --locked --list
cargo publish --locked --all-features --dry-run --registry crates-io
```

Review the file list and run the dry run for the same version and feature selection you plan to publish. Cargo creates and verifies the local archive under `target/package/` during the dry run. For an intentionally reviewed local checkout that still has uncommitted files, add `--allow-dirty` to the packaging and publish commands. [Cargo publish reference](https://doc.rust-lang.org/cargo/commands/cargo-publish.html)

## Authenticate and publish

Sign in to crates.io, verify your account email, and create an API token with permission to publish the crate. Use `cargo login` and paste the token at its interactive prompt. Then run the upload command.

```sh
cargo login --registry crates-io
cargo publish --locked --all-features --registry crates-io
```

If `dezhban` is already registered, publishing requires ownership of that name. After publishing, check the crate page and the docs.rs build. A published version cannot be overwritten. Increase the version in `Cargo.toml` for subsequent releases and update the changelog and lockfile before the next dry run. [Cargo Book publishing guide](https://doc.rust-lang.org/cargo/reference/publishing.html)

## Install from the registry

After crates.io indexes the release, use `cargo add dezhban` in a consumer project. The Cargo manifest configures docs.rs to build the API reference with all features. [docs.rs build metadata](https://docs.rs/about/metadata)
