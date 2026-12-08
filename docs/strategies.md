# Strategy guide

The first layer added to a pipeline is the first entered and the last exited. Put controls around the work they should count. The examples below show ordering from the outermost layer to the operation. Run the [all-strategies walkthrough](../examples/all_strategies.rs) to see these behaviors with a simulated clock and mock operations.

## Recover from transient errors

For a request that can safely be reissued, start with **total timeout → retry → per-attempt timeout → operation**. The total deadline covers backoff and attempts. Each per-attempt deadline starts fresh and clips to the total deadline. Select eligible errors or results with `Retry::when`. Return `Decision::RetryAfter` when a service provides a minimum wait. The initial operation counts toward `max_attempts`.

Use an execution budget to bound dispatched operations across retry, fallback, and hedging. Use a retry budget to cap additional attempts admitted by the retry layer. An attempt can pass that gate and still be rejected by an inner rate limiter or breaker.

## Protect an unhealthy dependency

Place a circuit breaker **inside retry** to observe each admitted attempt or **outside retry** to observe only the final outcome. The breaker enters half-open mode when an admission arrives after the configured break duration. Limit half-open probes to protect a recovering dependency. The count window tracks recent completed calls. The time window uses bounded time buckets.

Consider which layers should count breaker failures. For example, put the breaker outside a per-attempt timeout when the breaker should observe the timeout returned by that layer. Manual isolation rejects new work until reset.

## Choose a rate or concurrency limit

| Goal | Start with |
|---|---|
| Permit short bursts while controlling the average rate | Token bucket |
| Drain accumulated capacity at a steady rate | Leaky bucket |
| Count consumption against aligned periods | Fixed window |
| Smooth window boundaries with constant state | Sliding counter |
| Track exact request timestamps within a bounded history | Sliding log |
| Limit weighted concurrent work | Bulkhead |
| Change concurrency according to feedback | Adaptive limiter |

A limiter within retry charges each admitted attempt. A bulkhead inside retry releases its permit before backoff. Set the bulkhead queue timeout to zero for immediate load shedding. Use a bounded queue and a finite queue deadline when short waits are acceptable.

## Degrade gracefully

Use fallback for specific recoverable outcomes, such as a transport failure that permits a documented default. Placing fallback outside retry lets it decide after retries finish. The recovery operation receives the same context and consumes execution budget.

For an idempotent read that can safely run concurrently, hedge a slow primary request after a delay. A successful async hedge drops unfinished attempts. Scoped synchronous hedging waits for started workers to join, so worker operations must cooperate with cancellation. Use an execution budget to bound combined amplification.

## Coalesce repeated reads

Use a key that captures the resource, tenant, and any inputs that change the response. Place the cache outside downstream policies when a hit should skip them. Set entry capacity and TTL, and use a cache predicate to retain only suitable responses.

Opt in to single-flight when multiple callers may miss on the same key. It shares a successful fill and bounds both the number of tracked keys and the number of waiting callers per key. A failed or cancelled fill releases leadership so another caller can try.

## Observe outcomes

Use `Context::with_events` with `Metrics` or a custom `EventSink`. Include the pipeline name and final typed outcome in logs. Distinguish application errors from framework stops such as `Timeout`, `CircuitOpen`, and `RateLimited`. See [runtime integration](runtime-integration.md) for timer requirements and [concurrency](concurrency.md) for cancellation boundaries.
