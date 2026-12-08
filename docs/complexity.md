# Complexity and allocation

Times below exclude user callbacks, adapter scheduling, and operating-system wait time. A contended mutex adds scheduler-dependent delay. Let `n` count live entries or layers, `q` queued waiters, `b` breaker buckets, and `h` live hedge attempts.

| Operation | Best | Expected or amortized | Worst | Space and synchronization |
|---|---|---|---|---|
| Static layer dispatch | O(1) | O(1) | O(1) per layer visit | Stack or future state proportional to executed depth |
| Dynamic layer dispatch | O(1) | O(1) | O(1) per layer visit | O(n) boxed layers, boxed futures for async traversal |
| Built-in retry delay | O(1) | O(1) | O(1) | Fixed per-run state, shared seed sequence on atomic targets |
| Deadline calculation and cancellation check | O(1) | O(1) | O(1) | Local state, atomic read for std cancellation |
| Std cancellation registration | O(1) | O(1) with reusable slot at the ordinary path | O(q) slot search or hash collision | Bounded map and one retained waker per registration |
| Std cancellation broadcast | O(1) empty | O(q) | O(q) | Takes waiter map, wakes after unlocking |
| Budget spend | O(1) | O(1) without contention | CAS retries under concurrent spending | One atomic counter |
| Breaker admission or count update | O(1) | O(1) amortized | O(n) when ring grows | Bounded sample ring, a mutex and generation reference |
| Time-window breaker sample | O(1) | O(1) amortized per observation | O(b) expiry or ring growth | O(b) bounded buckets |
| Rate policy accounting | O(1) | O(1) | O(1) for bucket and counter algorithms | Fixed integer state and admission mutex |
| Sliding log rate accounting | O(1) | O(1) amortized | O(n) expiry or ring growth | Bounded entry log and running permit total |
| Immediate bulkhead accounting | O(1) | O(1) | O(1) apart from notifications | Fixed used and capacity counters |
| Queue registration, removal, wake | O(1) empty | O(q) when searching a queue or notifying | O(q) | Bounded tickets, a waker per async waiter, a condvar per gate |
| Adaptive feedback | O(1) | O(1) | O(q) on capacity change | Fixed controller state and bounded admission queue |
| Fallback | O(1) | O(n) in visited layers | O(n) in configured chain depth | Stack or future state, boxed nested diagnostics in alloc builds |
| Async hedge polling | O(1) | O(h) if several futures are pending | O(h) per poll | One boxed future per active attempt plus bounded handle storage |
| TTL/LRU lookup and eviction | O(1) | O(1) expected | O(n) hash collisions | Mutex, fixed-size keys, hash index and ordered links |
| Cache insertion or tracked fill | O(1) | O(1) amortized | O(n) collisions and resize, plus O(q) notification | Entry and flight bounds, shared values and per-flight waiter bounds |
| Event counters | O(1) | O(1) without contention | CAS retries on a hot counter | Fixed set of independent counters |

Hashable cache keys have fixed size. Configured maximum capacities bound logical storage. Collections grow lazily and can reserve extra capacity according to standard-library allocation policy. Retained values, outside-runtime registration, user callbacks, and operating-system resources are separate from these bounds. Static composition and built-in backoff have no mandatory boxing. The benchmark suite does not measure allocator calls.
