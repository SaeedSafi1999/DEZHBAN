# Runtime integration

Supply a `Clock` together with an `AsyncTimer` or `Sleeper` using the same clock domain. For an async runtime adapter, compute the duration from the deadline and that clock, create the runtime's sleep future, and await it. A deadline at or before now should resolve immediately. Dropping the adapter future should release its timer registration. Where an adapter is unavailable, the caller can still compose immediate strategies and use `NoTimer`.

An integration with an HTTP client or database driver can convert the context deadline into its own request timeout and map retry-after metadata into `Decision::RetryAfter`. The shipped examples use mock transport functions and compile as normal Cargo targets. Prefer using one `StdClock` per application clock domain and sharing it across policy instances.

Async hedging polls multiple futures within the parent task. It does not need a spawning adapter. Under `threaded`, `ThreadExecutor` can run synchronous hedges using scoped workers. It waits for started workers to join before returning. A caller-owned `ScopedExecutor` can supply equivalent behavior. Workers should observe cancellation promptly and enforce their own I/O deadlines.

## Troubleshooting

| Symptom | Check |
|---|---|
| An async wait never ends | The timer must use the context clock and wake at its deadline. Using `NoTimer` with positive wait times requires another source of progress. |
| Retry attempts are fewer than expected | Inspect the attempt cap, elapsed ceiling, execution and retry budgets, retry-after hints, and inner breaker or admission results. |
| A sync timeout returns later than its deadline | The user operation must return or observe its cooperative cancellation/deadline checkpoints. |
| Bulkhead requests time out with permits available | FIFO can intentionally reserve progress for a heavier head. Inspect the requested weights and capacity. |
| Cache fill returns queue-full | Increase the configured tracked-key or follower bound if the workload requires it, or use immediate handling for that stop. |
| Cancellation registration returns queue-full | Size the token for the simultaneously pending wait scopes sharing it. Nested timed layers can register independently. |
| Tests fail with `link.exe` missing on Windows | Run in a Visual Studio Developer Shell or select an installed Windows GNU toolchain and its linker. |
