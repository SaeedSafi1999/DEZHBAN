#![forbid(unsafe_code)]

use dezhban::{
    CancellationToken, Context, CounterBudget, Metrics, NoTimer, Outcome, Pipeline, StdClock,
    StdSleeper,
    breaker::{BreakerConfig, CircuitBreaker},
    bulkhead::{AdaptiveConfig, AdaptiveLimiter, Bulkhead},
    cache::{Cache, CacheConfig, CacheKey, SingleFlight},
    fallback::Fallback,
    hedge::{DuplicateExecution, Hedge, HedgeConfig},
    rate_limit::{Algorithm, RateConfig, RateLimiter},
    retry::{Backoff, Jitter, Retry, RetryConfig},
    timeout::Timeout,
};
use std::{
    future::Future,
    hint::black_box,
    pin::pin,
    sync::{Arc, Barrier},
    task::{Context as TaskContext, Poll, Waker},
    time::{Duration, Instant},
};

const SAMPLES: usize = 7;

#[inline(never)]
fn direct(value: u32) -> u32 {
    value.wrapping_mul(3)
}

fn sample(label: &str, action: impl Fn()) {
    for _ in 0..256 {
        action();
    }
    for count in [500, 3000] {
        let mut latency = Vec::with_capacity(SAMPLES * count);
        let mut aggregate = Duration::ZERO;
        for _ in 0..SAMPLES {
            let start = Instant::now();
            for _ in 0..count {
                action();
            }
            aggregate += start.elapsed();
            for _ in 0..count {
                let start = Instant::now();
                action();
                latency.push(start.elapsed().as_nanos());
            }
        }
        latency.sort_unstable();
        let percentile = |p: usize| latency[(p * latency.len()).div_ceil(100) - 1];
        let mean = latency.iter().sum::<u128>() as f64 / latency.len() as f64;
        let throughput = (SAMPLES * count) as f64 / aggregate.as_secs_f64();
        println!(
            "{label:25} {count:5} {throughput:12.0} {mean:10.1} {:8} {:8} {:8}",
            percentile(50),
            percentile(95),
            percentile(99)
        );
    }
}

fn immediate<F: Future>(work: F) -> F::Output {
    let mut work = pin!(work);
    match work
        .as_mut()
        .poll(&mut TaskContext::from_waker(Waker::noop()))
    {
        Poll::Ready(value) => value,
        Poll::Pending => panic!("benchmark case must be immediately ready"),
    }
}

fn contention(clock: &StdClock, bulkhead: &Bulkhead, threads: usize) {
    for count in [500, 3000] {
        let mut runs = Vec::with_capacity(SAMPLES);
        let mut latency = Vec::with_capacity(SAMPLES * threads * count);
        for _ in 0..SAMPLES {
            let ready = Barrier::new(threads + 1);
            let start = Barrier::new(threads + 1);
            std::thread::scope(|scope| {
                let mut workers = Vec::with_capacity(threads);
                for _ in 0..threads {
                    workers.push(scope.spawn(|| {
                        let mut local = Vec::with_capacity(count);
                        for _ in 0..64 {
                            let _permit = bulkhead
                                .acquire(Context::new(clock), 1, Duration::from_secs(5))
                                .unwrap();
                        }
                        ready.wait();
                        start.wait();
                        for _ in 0..count {
                            let started = Instant::now();
                            drop(black_box(
                                bulkhead
                                    .acquire(Context::new(clock), 1, Duration::from_secs(5))
                                    .unwrap(),
                            ));
                            local.push(started.elapsed().as_nanos());
                        }
                        local
                    }));
                }
                ready.wait();
                let started = Instant::now();
                start.wait();
                for worker in workers.drain(..) {
                    latency.extend(worker.join().unwrap());
                }
                runs.push(started.elapsed());
            });
        }
        latency.sort_unstable();
        let percentile = |p: usize| latency[(p * latency.len()).div_ceil(100) - 1];
        let mean = latency.iter().sum::<u128>() as f64 / latency.len() as f64;
        let throughput =
            (SAMPLES * threads * count) as f64 / runs.iter().sum::<Duration>().as_secs_f64();
        let label = format!("bulkhead / {threads} threads");
        println!(
            "{label:25} {count:5} {throughput:12.0} {mean:10.1} {:8} {:8} {:8}",
            percentile(50),
            percentile(95),
            percentile(99)
        );
    }
}

fn main() {
    println!("case                      sample        ops/s    mean ns   p50 ns   p95 ns   p99 ns");
    let clock = StdClock::new();
    let context = Context::new(&clock);
    let retry_config = RetryConfig {
        backoff: Backoff::Fixed(Duration::ZERO),
        jitter: Jitter::None,
        ..RetryConfig::default()
    };
    let breaker = CircuitBreaker::new(BreakerConfig::default()).unwrap();
    let bulkhead = Bulkhead::new(4, 16, true).unwrap();
    let retry = Pipeline::builder()
        .layer(Retry::new(retry_config).unwrap())
        .build();
    let circuit = Pipeline::builder().layer(breaker.layer()).build();
    let timeout = Pipeline::builder()
        .layer(Timeout::after(Duration::from_secs(1)))
        .build();
    let fallback = Pipeline::builder()
        .layer(Fallback::new(
            |res: &Outcome<u32, ()>, _: Context<'_>| res.is_err(),
            |_: Context<'_>| Ok(3),
        ))
        .build();
    let adaptive = AdaptiveLimiter::new(AdaptiveConfig {
        minimum: 1,
        initial: 4,
        maximum: 8,
        samples: 32,
        cooldown: Duration::from_millis(1),
        target_latency: Duration::from_millis(10),
        queue_capacity: 0,
    })
    .unwrap();
    let adaptive = Pipeline::builder()
        .layer(adaptive.layer(1, Duration::ZERO))
        .build();
    let hedge = Pipeline::builder()
        .layer(
            Hedge::new(HedgeConfig {
                max_attempts: 2,
                max_parallel: 2,
                delay: Duration::ZERO,
                duplicate_execution: DuplicateExecution::Allowed,
            })
            .unwrap(),
        )
        .build();
    let cache = Cache::new(CacheConfig {
        capacity: 64,
        ttl: Duration::from_secs(60),
        single_flight: None,
    })
    .unwrap();
    cache
        .insert(CacheKey(1), Arc::new(3u32), context.now())
        .unwrap();
    let coalesced = Cache::new(CacheConfig {
        capacity: 64,
        ttl: Duration::from_secs(60),
        single_flight: Some(SingleFlight {
            keys: 4,
            waiters_per_key: 8,
            wait_timeout: Duration::from_secs(1),
        }),
    })
    .unwrap();
    let fill = Pipeline::builder()
        .layer(coalesced.layer(|_| CacheKey(1), |_: &u32| true))
        .build();
    let metrics = Metrics::default();
    let budget = CounterBudget::new(usize::MAX);
    let cancellation = CancellationToken::new();
    let composed = Pipeline::builder()
        .layer(Timeout::after(Duration::from_secs(1)))
        .layer(Retry::new(retry_config).unwrap())
        .layer(breaker.layer())
        .layer(bulkhead.layer(1, Duration::ZERO))
        .build();
    sample("direct call", || {
        black_box(direct(black_box(1)));
    });
    sample("retry success", || {
        black_box(retry.execute(context, &StdSleeper, |_| Ok::<_, ()>(3))).unwrap();
    });
    sample("retry second attempt", || {
        black_box(retry.execute(context, &StdSleeper, |ctx| {
            if ctx.attempt() == 1 { Err(()) } else { Ok(3) }
        }))
        .unwrap();
    });
    sample("circuit closed", || {
        black_box(circuit.execute(context, &StdSleeper, |_| Ok::<_, ()>(3))).unwrap();
    });
    sample("relative timeout", || {
        black_box(timeout.execute(context, &StdSleeper, |_| Ok::<_, ()>(3))).unwrap();
    });
    sample("fallback recovery", || {
        black_box(fallback.execute(context, &StdSleeper, |_| Err(()))).unwrap();
    });
    sample("adaptive concurrency", || {
        black_box(adaptive.execute(context, &StdSleeper, |_| Ok::<_, ()>(3))).unwrap();
    });
    sample("async hedge / one ready", || {
        black_box(immediate(hedge.execute_async(
            context,
            &NoTimer,
            |_| async { Ok::<_, ()>(3) },
        )))
        .unwrap();
    });
    sample("cache LRU hit", || {
        black_box(cache.get(CacheKey(1), context.now()).unwrap());
    });
    sample("cache single-flight miss", || {
        black_box(coalesced.invalidate(CacheKey(1))).unwrap();
        black_box(fill.execute(context, &StdSleeper, |_| Ok::<_, ()>(Arc::new(3)))).unwrap();
    });
    sample("bulkhead immediate", || {
        drop(black_box(bulkhead.try_acquire(context, 1).unwrap()));
    });
    sample("budget + cancellation", || {
        let p = Pipeline::builder().build();
        black_box(
            p.execute(
                context
                    .with_budget(&budget)
                    .with_cancellation(&cancellation),
                &StdSleeper,
                |_| Ok::<_, ()>(3),
            ),
        )
        .unwrap();
    });
    sample("static stack", || {
        black_box(composed.execute(context, &StdSleeper, |_| Ok::<_, ()>(3))).unwrap();
    });
    sample("static stack + metrics", || {
        black_box(
            composed.execute(context.with_events(&metrics), &StdSleeper, |_| {
                Ok::<_, ()>(3)
            }),
        )
        .unwrap();
    });
    sample("cold breaker construct", || {
        let b = CircuitBreaker::new(black_box(BreakerConfig::default())).unwrap();
        black_box(b);
    });
    for (name, algorithm) in [
        ("token bucket", Algorithm::TokenBucket),
        ("leaky bucket", Algorithm::LeakyBucket),
        ("fixed window", Algorithm::FixedWindow),
        ("sliding counter", Algorithm::SlidingCounter),
        (
            "sliding log",
            Algorithm::SlidingLog {
                max_entries: 100_000,
            },
        ),
    ] {
        let limiter = RateLimiter::new(
            RateConfig {
                algorithm,
                limit: u32::MAX,
                burst: u32::MAX,
                period: Duration::from_secs(60),
                queue_capacity: 0,
                fifo: false,
            },
            context.now(),
        )
        .unwrap();
        sample(name, || black_box(limiter.try_acquire(context, 1)).unwrap());
    }
    let contended = Bulkhead::new(1, 16, false).unwrap();
    for threads in [1, 4, 8] {
        contention(&clock, &contended, threads);
    }
}
