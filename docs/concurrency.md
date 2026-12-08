# Concurrency and cancellation

## Shared state

Each stateful strategy serializes state updates with a standard mutex. A cancelled or dropped bulkhead permit releases exactly its weight. A half-open circuit probe holds an identity for its admission generation. Manual reset, manual isolation, and automatic transitions replace that identity, so stale completions cannot change the new generation. A cache flight is similarly fenced by identity. Invalidating a tracked key wakes its followers and prevents the superseded leader from publishing.

User operations, listeners, cache predicates and key extractors, and waker calls run outside strategy locks. Locks are released before awaiting. User operation and listener panics propagate. RAII releases owned resources during unwinding. Wake calls isolate a panicking custom waker so it cannot interrupt notification of other waiting tasks. If a normal shared-state mutex is poisoned, admissions report `Stop::StatePoisoned`. Drop and token cleanup use the poisoned guard to repair registrations or release permits.

## Waiters and fairness

Blocking waiters recheck their predicate after condition-variable wakeups. Blocking admission checks caller cancellations at intervals of up to 50 ms when a separate signal is present, in addition to processing gate notifications. Scheduling can extend the observed interval. Async registrations keep the latest waker and remove themselves on drop. Cancellation and deadlines are checked before admission. Once a rate admission succeeds the consumption is committed. A bulkhead admission immediately becomes a permit guard.

FIFO mode orders feasible queued requests and can delay light requests behind a heavier head. A request that becomes impossible after a limit reduction is rejected when it resumes. A queue of size zero is intended for immediate admission using a zero queue timeout. Opportunistic mode allows barging. FIFO async releases wake the head of the queue. Blocking waiters share a condition variable and opportunistic async mode can wake all bounded waiters, so heavily contended queues can incur scheduler overhead.

## Cancellation and deadlines

Synchronous code cooperates via `Context::check`, `is_cancelled`, or a client API that honors the passed deadline. An async timeout drops the polled future and its owned guards. Transport-side or independently spawned work follows that system's cancellation behavior. Use one clock domain per execution and shared policy instance. At a poll boundary, cancellation observed alongside expiry takes precedence, then deadline expiry, then operation completion. Queue timeouts use a distinct typed stop.

Std cancellation publishes the terminal bit using an acquire-release swap. Readers use acquire loads. The waiter mutex serializes registration with cancellation and prevents a lost wakeup. Execution budgets, metrics, and jitter seed sequences use relaxed atomics because they publish only independent numerical state. A metrics snapshot can span concurrent updates.

Cache single-flight applies to cache misses when explicitly enabled. Successful fills are shared by reference count. Failed or uncached fills release leadership so another waiter can try. Invalidation fences tracked flights. With single-flight disabled, concurrent fills are independent and an in-progress fill can populate a recently invalidated key. Cache capacity counts entries and tracked flights, with value size controlled by the caller.
