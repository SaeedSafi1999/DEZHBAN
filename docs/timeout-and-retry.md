# What does a 60 ms timeout cover when a request retries?

Say an inventory request fails after 40 ms. You wait 10 ms and try again. The second attempt takes 40 ms too, so both calls are individually under 60 ms and the caller has waited 90 ms. Whether that counts as a timeout depends on where you put it.

| Layers from outermost to innermost | Result |
|---|---|
| Timeout of 60 ms → Retry → Request | The whole call has 60 ms, including the wait. The result is a timeout. |
| Retry → Timeout of 60 ms → Request | Each attempt gets its own 60 ms. The second succeeds and the caller gets the result after 90 ms. |

The [example](../examples/retry_and_breaker.rs) runs both versions with the same mock request and a simulated clock. You can run it from the project directory.

```sh
cargo run --example retry_and_breaker
```

The example is synchronous. The second call in the first version returns control after the deadline and dezhban reports the timeout then. In an HTTP client, pass the propagated deadline to the request so the client can stop waiting at the right time. See [runtime integration](runtime-integration.md) for async timers and cancellation.

## Where the circuit breaker goes

The example also runs a pipeline with this order.

```text
Total timeout → Retry → Circuit breaker → Request
```

The breaker sees individual attempts because it's inside retry. Two failed requests open it. The retry policy can ask for a third attempt, but the breaker returns `CircuitOpen` before the mock service is called again. After the break duration, a successful probe closes the circuit.

Move the breaker outside retry if it should count one final outcome per caller request. To combine both time limits, keep a total timeout outside retry and put the per-attempt timeout inside it. Each attempt gets the earlier of the two deadlines.
