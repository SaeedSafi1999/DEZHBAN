# dezhban

Compose retries, deadlines, circuit breakers, and resource limits around a Rust operation. `dezhban` has **zero third-party dependencies**, runs synchronous code and async futures, and supports a `no_std` core. It requires Rust 1.85 or newer and forbids unsafe code.

[crates.io](https://crates.io/crates/dezhban) · [API reference](https://docs.rs/dezhban) · [Strategy guide](docs/strategies.md) · [Benchmarks](docs/benchmarks.md)

## Install

After the first release, add the crate from crates.io.

```sh
cargo add dezhban
```

Use a path dependency if your consumer project lives next to the checkout.

```toml
[dependencies]
dezhban = { path = "../dezhban" }
```

The default `std` feature includes the shared circuit breaker, rate limiters, bulkhead, and cache. Use `default-features = false` for the core policies or enable `threaded` for scoped synchronous hedging. [See the feature matrix.](docs/compatibility.md)

## Quick start

Give an inventory request up to three attempts under a single one-second deadline. Layers run from outermost to innermost in builder order, so the timeout surrounds retries and their backoff.

```rust
use dezhban::{
    Context, Pipeline, StdClock, StdSleeper,
    retry::{Backoff, Jitter, Retry, RetryConfig},
    timeout::Timeout,
};
use std::time::Duration;

fn main() -> Result<(), dezhban::ConfigError> {
    let clock = StdClock::new();
    let retry = Retry::new(RetryConfig {
        max_attempts: 3,
        backoff: Backoff::Fixed(Duration::from_millis(5)),
        jitter: Jitter::None,
        ..RetryConfig::default()
    })?;
    let inventory = Pipeline::builder()
        .named("inventory")
        .layer(Timeout::after(Duration::from_secs(1)))
        .layer(retry)
        .build();

    let stock = inventory.execute(Context::new(&clock), &StdSleeper, |ctx| {
        if ctx.attempt() == 1 {
            Err("inventory service unavailable")
        } else {
            Ok(12)
        }
    });
    assert_eq!(stock, Ok(12));
    Ok(())
}
```

A timeout inside retry gives each attempt a fresh deadline, capped by any outer deadline. Synchronous operations observe deadlines at cooperative checkpoints. [Compare both orders in a runnable example.](docs/timeout-and-retry.md)

## Async use

Pass a timer adapter that uses the same clock as the execution context. For a pipeline that never waits on time, use `NoTimer`.

```rust
use dezhban::{Context, NoTimer, Outcome, Pipeline, StdClock};

async fn fetch_profile() -> Outcome<&'static str, &'static str> {
    let clock = StdClock::new();
    let profiles = Pipeline::builder().named("profiles").build();

    profiles.execute_async(Context::new(&clock), &NoTimer, |_| async {
        Ok("active")
    }).await
}
```

Runtime adapters can translate the context deadline into an HTTP request or database timeout. [See the runtime integration guide.](docs/runtime-integration.md)

## Pick a strategy

| Situation | Strategy |
|---|---|
| A failure may be transient | Retry with bounded attempts, backoff, jitter, and retry-after hints |
| A request has an overall time limit | Total and per-attempt timeouts with deadline propagation |
| A dependency keeps failing | Circuit breaker with count- or time-based sampling and half-open probes |
| Requests arrive in bursts | Token bucket, leaky bucket, fixed window, sliding counter, or sliding log |
| In-flight work needs a bound | Weighted bulkhead, bounded queues, and adaptive concurrency |
| A degraded response is acceptable | Conditional fallback with typed outcomes |
| A slow read can safely run twice | Delayed hedging with explicit duplicate-execution opt-in |
| Multiple callers want the same value | Bounded TTL/LRU cache with optional single-flight fills |

Cancellation, execution and retry budgets, and structured metrics are shared through `Context`. Use the static builder for compile-time composition or the `dynamic` module when policy selection happens at runtime.

## Run the examples

| Example | What it shows |
|---|---|
| [`retry_and_breaker`](examples/retry_and_breaker.rs) | Compare a total deadline with a per-attempt timeout, then see a breaker open and recover |
| [`all_strategies`](examples/all_strategies.rs) | A printed walkthrough of every strategy, including both hedging modes and all five rate limiters |
| [`integrations`](examples/integrations.rs) | Synchronous HTTP-style retry, database fallback, and a background job |
| [`async_service`](examples/async_service.rs) | Async retry and immediate concurrency admission |

```sh
cargo run --example all_strategies --all-features
```

## Documentation

- [Compare total and per-attempt timeouts](docs/timeout-and-retry.md)
- [Choose and order strategies](docs/strategies.md)
- [Understand the pipeline and typed outcomes](docs/architecture.md)
- [Wire up clocks, timers, and clients](docs/runtime-integration.md)
- [Check feature and platform support](docs/compatibility.md)
- [Review concurrency guarantees and costs](docs/concurrency.md)
- [Read algorithmic complexity and measured benchmarks](docs/complexity.md) · [Benchmark results](docs/benchmarks.md)
- [Build and publish a release](docs/publishing.md)

## License

Available under the [MIT license](LICENSE-MIT) or [Apache License 2.0](LICENSE-APACHE).
