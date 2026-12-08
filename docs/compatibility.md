# Feature and platform compatibility

Features are additive. `std` is enabled by default and includes `alloc`. `threaded` adds the built-in scoped worker adapter for synchronous hedging and includes `std`.

| Policy | Core | Alloc | Std |
|---|---|---|---|
| Named static, nested, conditional, custom pipelines | Sync and async | Same | Same |
| Dynamic pipelines | — | Sync and async | Same |
| Retry and non-cryptographic jitter | With user adapters | Same | Standard blocking adapter |
| Deadlines and timeout | Cooperative sync and timer-driven async | Same | Monotonic standard clock |
| Execution and retry budgets | Budget interface and atomic counter on pointer-atomic targets | Same | Shared counter |
| Cooperative cancellation | Caller-provided signal and optional wake registration | Same | Bounded wakeable token |
| Fallback | Sync and async | Adds full nested fallback diagnostics | Same |
| Circuit breaker | — | — | Sync and async |
| Rate limiting | — | — | Immediate, blocking, and async |
| Bulkhead, load shedding, and concurrency control | — | — | Immediate, blocking, and async |
| Adaptive concurrency | — | — | Sync and async |
| Hedging | — | Async | Async and optional threaded sync |
| Cache and single-flight | — | — | Sync and async |
| Structured events and execution metrics | Borrowed events | Same | Shared saturating metrics |

Async layers expose runtime-neutral futures that can run on a local executor. The generic `AsyncStrategy` contract does not promise that its returned future is `Send`. Static concrete async futures can be usable on a multi-threaded executor when all captured data and concrete futures satisfy its bounds. The dynamic async pipeline exposes local boxed futures.

Initial development ran all tests, including the README doctests, on Windows GNU using Rust 1.85.0 and 1.100.1. Benchmarks used Rust 1.100.1. Windows MSVC, Linux x86-64, and macOS ARM64 passed compilation checks. Bare-metal `thumbv6m-none-eabi` passed both core-only and `alloc` compilation checks. An application that links the `alloc` configuration must supply an allocator. The standalone CI workflow defines native Windows, Linux, and macOS test jobs. See [progress](progress.md) for executed checks.
