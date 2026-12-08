# Benchmarks

Run `cargo bench` from the package directory. The harness uses only `std`. It runs a direct-call baseline, individual strategies, a composed pipeline, and a high-contention bulkhead. Each single-thread scenario uses 256 warm-up calls and seven samples of 500 and 3,000 operations. It measures aggregate throughput separately from per-operation latency. Multi-threaded runs use 1, 4, and 8 workers against one bulkhead permit. They start together after a per-worker warm-up and include worker completion and timing overhead in throughput.

## Recorded Windows run

Windows NT 10.0.19045, Intel Core i5-14400, 16 logical processors. Rust and Cargo 1.100.1, LLVM 23.1.5, `x86_64-pc-windows-gnu`, default optimized Cargo bench profile. Run on 2026-12-08 using `cargo bench --locked` with that toolchain. The table shows the 3,000-operation samples.

| Case | Operations/s | Mean ns | P50 ns | P95 ns | P99 ns |
|---|---:|---:|---:|---:|---:|
| direct call | 2,210,526,316 | 21.6 | 0 | 100 | 100 |
| retry success | 22,744,503 | 65.3 | 100 | 100 | 100 |
| retry second attempt | 8,483,820 | 138.3 | 100 | 200 | 200 |
| circuit closed | 7,237,137 | 159.1 | 200 | 200 | 200 |
| relative timeout | 7,131,214 | 161.9 | 200 | 200 | 200 |
| fallback recovery | 52,737,318 | 38.9 | 0 | 100 | 100 |
| adaptive concurrency | 6,976,744 | 165.4 | 200 | 200 | 200 |
| async hedge / one ready | 3,721,821 | 290.1 | 300 | 300 | 500 |
| cache LRU hit | 11,034,628 | 115.0 | 100 | 200 | 200 |
| cache single-flight miss | 2,705,802 | 390.5 | 400 | 400 | 600 |
| bulkhead immediate | 16,019,529 | 82.7 | 100 | 100 | 100 |
| budget + cancellation | 40,721,350 | 47.9 | 0 | 100 | 100 |
| static stack | 2,048,281 | 511.6 | 500 | 600 | 600 |
| static stack + metrics | 1,794,366 | 583.0 | 600 | 600 | 700 |
| cold breaker construct | 16,581,129 | 84.4 | 100 | 100 | 100 |
| token bucket | 22,508,039 | 68.0 | 100 | 100 | 100 |
| leaky bucket | 21,961,933 | 68.7 | 100 | 100 | 100 |
| fixed window | 20,738,692 | 73.1 | 100 | 100 | 100 |
| sliding counter | 21,002,100 | 72.1 | 100 | 100 | 100 |
| sliding log | 17,168,084 | 77.8 | 100 | 100 | 100 |
| bulkhead / 1 threads | 5,735,824 | 128.5 | 100 | 200 | 200 |
| bulkhead / 4 threads | 1,080,614 | 3623.9 | 2800 | 10200 | 15900 |
| bulkhead / 8 threads | 559,422 | 14093.3 | 8000 | 48800 | 78400 |

The small timings exhibit timer quantization. A zero percentile indicates that the operation was shorter than the observed clock tick. The baseline uses a simple direct function call, while strategy cases include the relevant admission, synchronization, or outcome handling. The single-flight miss includes invalidation and an uncontended fill. The async hedge case measures the ready-first-attempt path. The contention rows are synthetic and reflect thread scheduling. No allocator call counts, resident-memory figures, or comparisons with other libraries were measured.
