# Project progress

Phases 0 through 6 produced the architecture, foundation, static and dynamic strategy pipelines, primary and resource-protection strategies, advanced strategies, and observability. Phase 7 added and ran the benchmark harness. Phases 8 and 9 added hardening tests, compiling examples, compatibility guidance, CI configuration, licensing, and a verified local Cargo archive.

## Verification

| Check | Result |
|---|---|
| Rust 1.100.1, Windows GNU | 2 unit tests, 29 integration tests, and 2 README doctests passed |
| Rust 1.85.0, Windows GNU | The same 33 tests and the core-only build passed |
| Windows MSVC, Linux x86-64, macOS ARM64 | All-feature, all-target Cargo compilation checks passed |
| Bare-metal ARMv6-M | Core-only and alloc-only builds compiled |
| Cargo features | All eight explicit feature selections compiled |
| Quality and release | Formatting, default and all-feature Clippy with warnings denied, API docs, both examples, optimized build, benchmarks, and package verification passed |
| Dependency audit | Cargo metadata, the lockfile, and Cargo tree reported one package and zero dependencies |

Native execution was performed on Windows GNU. The standalone CI workflow defines native Windows, Linux, and macOS jobs. The local package archive is `target/package/dezhban-0.1.0.crate`.

Key decisions and limitations are tracked in the [architecture](architecture.md), [compatibility](compatibility.md), [concurrency](concurrency.md), and [benchmark](benchmarks.md) guides. The documented timing, cancellation, diagnostics, contention, and allocation caveats are part of the current interface.
