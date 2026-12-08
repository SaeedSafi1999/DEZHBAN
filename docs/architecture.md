# Architecture

The pipeline owns a statically typed sequence of strategies. Each strategy receives the same execution context and a continuation representing its inner layers. Only policy-specific state lives inside a strategy. Dynamic composition uses an explicitly allocated pipeline with typed outcome and runtime adapter parameters.

```mermaid
flowchart TD
    E[Execution context] --> A[Total timeout]
    A --> R[Retry]
    R --> T[Per-attempt timeout]
    T --> B[Circuit breaker]
    B --> L[Bulkhead]
    L --> O[Operation]
```

## Ordering and state

The first added layer is outermost. Place a timeout outside retry to cover the full call, including backoff. Place a timeout inside retry to create a fresh child deadline per attempt. An outer circuit breaker classifies the final outcome. An inner breaker classifies each admitted attempt. Cancellation of an unfinished operation releases its probe and skips sample recording. Order a breaker outside a timeout when it should record the timeout outcome returned by that inner layer.

A bulkhead outside retry keeps its permit during backoff. A bulkhead inside retry releases it when an attempt finishes. A cache hit skips all inner layers and leaves the execution budget untouched. The terminal operation and any fallback operation consume one execution-budget unit at dispatch. Retry budgets count retries admitted by the retry layer, which can still be rejected by an inner layer.

`max_attempts` includes the first call. The retry elapsed ceiling applies to dispatching additional attempts. Use an outer timeout to bound execution of the initial call and any attempt already in progress. A retry-after hint is a minimum delay and may exceed the cap on calculated backoff. If waiting would reach or exceed a deadline, the retry layer returns exhaustion with the last eligible outcome. The windowed rate limiter keeps its period and algorithm when limits change.

## Extension points

Implement `Strategy` and `AsyncStrategy` to create layers. User operations and generic strategy continuations are repeatable `Fn` factories. Stateful callers can put their state in their own synchronization primitive. Use `When` for context-based policy selection or the `dynamic` module for runtime-selected layer lists. A named static pipeline can itself be another static or dynamic pipeline's layer. The dynamic async variant boxes futures at each boundary.

`Context` provides the operation with the effective deadline, cancellation state, pipeline name, and retry and hedge indices. Use `EventSink` for structured callbacks and capture request metadata in the per-execution listener. Shared state considers all calls made through the same strategy instance.

## Outcome and policy migration

Match `Error::Operation` to classify transport or user failures and `Error::Stopped` to classify framework stops. A result-based policy can retain an unacceptable success through `Cause::Rejected`. Retry, fallback, and hedging retain terminal causes. The alloc build preserves nested fallback failures through boxed diagnostics. Core-only nested fallback reduces previous aggregate failures to their terminal cause.

When migrating a retry loop, translate a limit of three retries into four maximum attempts. Translate relative timeouts into context deadlines or timeout layers, depending on which stages the deadline should cover. Move any existing duplicate-execution checks to the call site that explicitly configures hedging.
