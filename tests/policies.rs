#![forbid(unsafe_code)]
#![cfg(feature = "std")]

mod support;

use dezhban::{
    AsyncTimer, CancellationToken, Cause, Clock, Context, CounterBudget, Error, Event, Metrics,
    NoTimer, Outcome, Pipeline, StdSleeper, Stop,
    breaker::{BreakerConfig, CircuitBreaker, Window},
    bulkhead::{AdaptiveConfig, AdaptiveLimiter, Bulkhead},
    cache::{Cache, CacheConfig, CacheKey, SingleFlight},
    dynamic::{DynamicAsyncPipeline, DynamicPipeline},
    fallback::Fallback,
    hedge::{DuplicateExecution, Hedge, HedgeConfig},
    rate_limit::{Algorithm, RateConfig, RateLimiter},
    retry::{Backoff, Decision, Jitter, Retry, RetryConfig, SeededRandom},
    timeout::Timeout,
};
use std::{
    future::{pending, poll_fn},
    panic::{AssertUnwindSafe, catch_unwind},
    pin::{Pin, pin},
    sync::{
        Arc, Barrier,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Poll, Waker},
    time::Duration,
};
use support::{Fake, Signals, ms, poll};

fn retry(attempts: u32) -> Retry {
    Retry::new(RetryConfig {
        max_attempts: attempts,
        backoff: Backoff::Fixed(ms(5)),
        jitter: Jitter::None,
        ..RetryConfig::default()
    })
    .unwrap()
}

#[test]
fn retry_counts_leaf_calls_and_shared_budget() {
    let clock = Fake::default();
    let attempts = CounterBudget::new(4);
    let retries = CounterBudget::new(1);
    let calls = AtomicUsize::new(0);
    let p = Pipeline::builder().layer(retry(4)).build();
    let outcome = p.execute(
        Context::new(&clock)
            .with_budget(&attempts)
            .with_retry_budget(&retries),
        &clock,
        |_| {
            calls.fetch_add(1, Ordering::Relaxed);
            Err::<(), _>("temporary")
        },
    );
    assert_eq!(outcome, Err(Stop::RetryBudgetExhausted.into()));
    assert_eq!(calls.load(Ordering::Relaxed), 2);
    assert_eq!(attempts.remaining(), 2);
    assert_eq!(retries.remaining(), 0);
}

#[test]
fn result_retry_preserves_final_value_and_honors_retry_after() {
    let clock = Fake::default();
    let retry = retry(2).when(|_: &Outcome<u16, ()>, _: Context<'_>| Decision::RetryAfter(ms(30)));
    let p = Pipeline::builder().layer(retry).build();
    let result = p.execute(Context::new(&clock), &clock, |ctx| {
        Ok::<_, ()>(ctx.attempt() as u16)
    });
    assert_eq!(clock.now(), ms(30));
    assert_eq!(
        result,
        Err(Error::RetryExhausted {
            attempts: 2,
            last: Cause::Rejected(2)
        })
    );
}

#[test]
fn elapsed_retry_ceiling_and_overflow_are_bounded() {
    let clock = Fake::default();
    let config = RetryConfig {
        max_elapsed: Some(ms(5)),
        backoff: Backoff::Fixed(ms(5)),
        jitter: Jitter::None,
        ..RetryConfig::default()
    };
    let p = Pipeline::builder()
        .layer(Retry::new(config).unwrap())
        .build();
    let result = p.execute(Context::new(&clock), &clock, |_| Err::<(), _>("error"));
    assert!(matches!(
        result,
        Err(Error::RetryExhausted { attempts: 1, .. })
    ));
    clock.advance(ms(1));
    assert!(Context::new(&clock).with_timeout(Duration::MAX).is_err());
    assert!(
        Retry::new(RetryConfig {
            max_attempts: 0,
            ..config
        })
        .is_err()
    );
}

#[test]
fn outer_and_inner_deadlines_have_distinct_ordering() {
    let clock = Fake::default();
    let timeouts = |outcome: &Outcome<u32, ()>, _: Context<'_>| {
        if matches!(outcome, Err(Error::Stopped(Stop::Timeout))) {
            Decision::Retry
        } else {
            Decision::Return
        }
    };
    let inner = Pipeline::builder()
        .layer(retry(2).when(timeouts))
        .layer(Timeout::after(ms(10)))
        .build();
    let out = inner.execute(Context::new(&clock), &clock, |ctx| {
        if ctx.attempt() == 1 {
            clock.advance(ms(12));
        }
        Ok::<_, ()>(ctx.attempt())
    });
    assert_eq!(out, Ok(2));
    let outer = Pipeline::builder()
        .layer(Timeout::after(ms(10)))
        .layer(retry(2).when(timeouts))
        .build();
    let out = outer.execute(Context::new(&clock), &clock, |_| {
        clock.advance(ms(30));
        Ok::<_, ()>(0)
    });
    assert_eq!(out, Err(Stop::Timeout.into()));
}

#[test]
fn nested_conditional_pipeline_propagates_context() {
    let clock = Fake::default();
    let inner = Pipeline::builder()
        .named("child")
        .layer(dezhban::When(
            Timeout::after(Duration::ZERO),
            |ctx: Context<'_>| ctx.name() == Some("other"),
        ))
        .build();
    let p = Pipeline::builder().named("parent").layer(inner).build();
    assert_eq!(
        p.execute(Context::new(&clock), &clock, |ctx| Ok::<_, ()>(ctx.name())),
        Ok(Some("child"))
    );
}

#[test]
fn async_timeout_prefers_deadline_and_drops_operation() {
    struct Guard<'a>(&'a AtomicUsize);
    impl Drop for Guard<'_> {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }
    let clock = Fake::default();
    let dropped = AtomicUsize::new(0);
    let waker = Arc::new(Signals::default());
    let p = Pipeline::builder().layer(Timeout::after(ms(10))).build();
    let mut work = pin!(p.execute_async(Context::new(&clock), &clock, |_| async {
        let _guard = Guard(&dropped);
        pending::<Result<(), ()>>().await
    }));
    assert!(poll(work.as_mut(), &waker.waker()).is_pending());
    assert_eq!(clock.waiters(), 1);
    clock.advance(ms(10));
    assert!(waker.count() > 0);
    assert_eq!(
        poll(work.as_mut(), &waker.waker()),
        Poll::Ready(Err(Stop::Timeout.into()))
    );
    assert_eq!(dropped.load(Ordering::Relaxed), 1);
    assert_eq!(clock.waiters(), 0);
}

#[test]
fn async_retry_wait_can_be_cancelled() {
    let clock = Fake::default();
    let token = CancellationToken::new();
    let p = Pipeline::builder().layer(retry(2)).build();
    let waker = Arc::new(Signals::default());
    let mut work = pin!(p.execute_async(
        Context::new(&clock).with_cancellation(&token),
        &clock,
        |_| async { Err::<(), _>(7) }
    ));
    assert!(poll(work.as_mut(), &waker.waker()).is_pending());
    token.cancel();
    assert!(waker.count() > 0);
    assert_eq!(
        poll(work.as_mut(), &waker.waker()),
        Poll::Ready(Err(Stop::Cancelled.into()))
    );
    assert_eq!(clock.waiters(), 0);
}

#[test]
fn token_replaces_wakers_and_reclaims_registrations() {
    let token = CancellationToken::with_capacity(1);
    let original = Arc::new(Signals::default());
    let replacement = Arc::new(Signals::default());
    for _ in 0..64 {
        let mut wait = Box::pin(token.wait());
        assert!(poll(wait.as_mut(), &original.waker()).is_pending());
        let mut overflow = pin!(token.wait());
        assert_eq!(
            poll(overflow.as_mut(), Waker::noop()),
            Poll::Ready(Err(Stop::WaitQueueFull))
        );
        assert!(poll(wait.as_mut(), &replacement.waker()).is_pending());
    }
    let mut wait = pin!(token.wait());
    assert!(poll(wait.as_mut(), &replacement.waker()).is_pending());
    token.cancel();
    token.cancel();
    assert_eq!(original.count(), 0);
    assert_eq!(replacement.count(), 1);
    assert_eq!(poll(wait.as_mut(), Waker::noop()), Poll::Ready(Ok(())));
}

fn breaker(window: Window) -> CircuitBreaker {
    CircuitBreaker::new(BreakerConfig {
        window,
        minimum_throughput: 1,
        failure_count: Some(1),
        failure_ratio: None,
        break_duration: ms(10),
        half_open_probes: 1,
        ..BreakerConfig::default()
    })
    .unwrap()
}

#[test]
fn breaker_recovery_and_stale_half_open_completion() {
    let clock = Fake::default();
    let b = breaker(Window::Count(4));
    let p = Pipeline::builder().layer(b.layer()).build();
    let ctx = Context::new(&clock);
    assert_eq!(
        p.execute(ctx, &clock, |_| Err::<(), _>("down")),
        Err(Error::Operation("down"))
    );
    assert_eq!(
        p.execute(ctx, &clock, |_| Ok::<_, ()>(())),
        Err(Stop::CircuitOpen.into())
    );
    clock.advance(ms(10));
    let result = p.execute(ctx, &clock, |_| {
        b.isolate(ctx).unwrap();
        Ok::<_, ()>(())
    });
    assert_eq!(result, Ok(()));
    assert_eq!(b.state().unwrap(), dezhban::CircuitState::Isolated);
    b.reset(ctx).unwrap();
    assert_eq!(b.state().unwrap(), dezhban::CircuitState::Closed);
}

#[test]
fn dropping_half_open_async_probe_releases_slot() {
    let clock = Fake::default();
    let b = breaker(Window::Count(4));
    let p = Pipeline::builder().layer(b.layer()).build();
    let ctx = Context::new(&clock);
    let _ = p.execute(ctx, &clock, |_| Err::<(), _>(()));
    clock.advance(ms(10));
    let mut probe = Box::pin(p.execute_async(ctx, &clock, |_| pending::<Result<(), ()>>()));
    assert!(poll(probe.as_mut(), Waker::noop()).is_pending());
    assert_eq!(
        p.execute(ctx, &clock, |_| Ok::<_, ()>(())),
        Err(Stop::CircuitOpen.into())
    );
    drop(probe);
    assert_eq!(p.execute(ctx, &clock, |_| Ok::<_, ()>(())), Ok(()));
    assert_eq!(b.state().unwrap(), dezhban::CircuitState::Closed);
}

#[test]
fn breaker_time_window_expires_and_counts_slow_calls() {
    let clock = Fake::default();
    let b = CircuitBreaker::new(BreakerConfig {
        window: Window::Time {
            buckets: 2,
            resolution: ms(10),
        },
        minimum_throughput: 2,
        failure_ratio: None,
        slow_call: Some(ms(3)),
        slow_ratio: Some(5_000),
        ..BreakerConfig::default()
    })
    .unwrap();
    let p = Pipeline::builder().layer(b.layer()).build();
    let ctx = Context::new(&clock);
    p.execute(ctx, &clock, |_| {
        clock.advance(ms(3));
        Ok::<_, ()>(())
    })
    .unwrap();
    clock.advance(ms(20));
    p.execute(ctx, &clock, |_| {
        clock.advance(ms(23));
        Ok::<_, ()>(())
    })
    .unwrap();
    assert_eq!(b.state().unwrap(), dezhban::CircuitState::Closed);
    p.execute(ctx, &clock, |_| Ok::<_, ()>(())).unwrap();
    assert_eq!(b.state().unwrap(), dezhban::CircuitState::Open);
}

#[test]
fn breaker_outside_retry_observes_final_result() {
    let clock = Fake::default();
    let outside = breaker(Window::Count(4));
    let inside = breaker(Window::Count(4));
    let outer = Pipeline::builder()
        .layer(outside.layer())
        .layer(retry(2))
        .build();
    let inner = Pipeline::builder()
        .layer(retry(2))
        .layer(inside.layer())
        .build();
    let leaf = |ctx: Context<'_>| {
        if ctx.attempt() == 1 {
            Err("temporary")
        } else {
            Ok(7)
        }
    };
    assert_eq!(outer.execute(Context::new(&clock), &clock, leaf), Ok(7));
    assert_eq!(outside.state().unwrap(), dezhban::CircuitState::Closed);
    assert_eq!(
        inner.execute(Context::new(&clock), &clock, leaf),
        Err(Stop::CircuitOpen.into())
    );
}

#[test]
fn bulkhead_fifo_cancellation_and_resize() {
    let clock = Fake::default();
    let bulkhead = Bulkhead::new(2, 2, true).unwrap();
    let context = Context::new(&clock);
    let held = bulkhead.try_acquire(context, 1).unwrap();
    let mut head = Box::pin(bulkhead.acquire_async(context, &clock, 2, ms(100)));
    let mut tail = Box::pin(bulkhead.acquire_async(context, &clock, 1, ms(100)));
    let signals = Arc::new(Signals::default());
    let waker = signals.waker();
    assert!(poll(head.as_mut(), &waker).is_pending());
    assert!(poll(tail.as_mut(), &waker).is_pending());
    assert!(matches!(
        bulkhead.try_acquire(context, 1),
        Err(Stop::BulkheadRejected)
    ));
    let mut overflow = pin!(bulkhead.acquire_async(context, &clock, 1, ms(100)));
    assert!(matches!(
        poll(overflow.as_mut(), &waker),
        Poll::Ready(Err(Stop::WaitQueueFull))
    ));
    bulkhead.set_capacity(1).unwrap();
    assert!(matches!(
        poll(head.as_mut(), &waker),
        Poll::Ready(Err(Stop::BulkheadRejected))
    ));
    drop(head);
    assert!(poll(tail.as_mut(), &waker).is_pending());
    drop(held);
    assert!(signals.count() > 0);
    let Poll::Ready(Ok(permit)) = poll(tail.as_mut(), &waker) else {
        panic!("tail lost its wakeup");
    };
    drop(permit);
    assert_eq!(bulkhead.in_flight(), Ok(0));
    assert_eq!(clock.waiters(), 0);
}

#[test]
fn bulkhead_unwind_and_listener_reentry() {
    let clock = Fake::default();
    let bulkhead = Bulkhead::new(1, 0, true).unwrap();
    let pipeline = Pipeline::builder()
        .layer(bulkhead.layer(1, Duration::ZERO))
        .build();
    let context = Context::new(&clock);
    let unwind = catch_unwind(AssertUnwindSafe(|| {
        let _: Outcome<(), ()> = pipeline.execute(context, &clock, |_| panic!("operation panic"));
    }));
    assert!(unwind.is_err());
    assert_eq!(bulkhead.in_flight(), Ok(0));
    let listener = |_: Option<&str>, _: Event| assert_eq!(bulkhead.in_flight(), Ok(0));
    let ctx = context.with_events(&listener);
    assert_eq!(pipeline.execute(ctx, &clock, |_| Ok::<_, ()>(())), Ok(()));
}

#[test]
fn dropped_async_admission_removes_queue_entry_and_timeout() {
    let clock = Fake::default();
    let ctx = Context::new(&clock);
    let bulkhead = Bulkhead::new(1, 1, true).unwrap();
    let _permit = bulkhead.try_acquire(ctx, 1).unwrap();
    let mut pending = Box::pin(bulkhead.acquire_async(ctx, &clock, 1, ms(10)));
    assert!(poll(pending.as_mut(), Waker::noop()).is_pending());
    drop(pending);
    assert_eq!(clock.waiters(), 0);
    let mut waiter = pin!(bulkhead.acquire_async(ctx, &clock, 1, ms(10)));
    assert!(poll(waiter.as_mut(), Waker::noop()).is_pending());
    clock.advance(ms(10));
    assert!(matches!(
        poll(waiter.as_mut(), Waker::noop()),
        Poll::Ready(Err(Stop::QueueTimeout))
    ));
}

#[test]
fn rate_limiter_algorithms_reject_and_recover() {
    for algorithm in [
        Algorithm::TokenBucket,
        Algorithm::LeakyBucket,
        Algorithm::FixedWindow,
        Algorithm::SlidingCounter,
        Algorithm::SlidingLog { max_entries: 4 },
    ] {
        let clock = Fake::default();
        let ctx = Context::new(&clock);
        let limiter = RateLimiter::new(
            RateConfig {
                algorithm,
                limit: 4,
                burst: 4,
                period: ms(10),
                queue_capacity: 2,
                fifo: true,
            },
            clock.now(),
        )
        .unwrap();
        assert_eq!(limiter.try_acquire(ctx, 4), Ok(()));
        assert_eq!(limiter.try_acquire(ctx, 1), Err(Stop::RateLimited));
        let mut waiting = pin!(limiter.acquire_async(ctx, &clock, 1, ms(30)));
        assert!(poll(waiting.as_mut(), Waker::noop()).is_pending());
        clock.advance(ms(20));
        assert_eq!(
            poll(waiting.as_mut(), Waker::noop()),
            Poll::Ready(Ok(())),
            "{algorithm:?}"
        );
        assert_eq!(limiter.set_limits(clock.now(), 1, 1), Ok(()));
        assert_eq!(limiter.try_acquire(ctx, 2), Err(Stop::RateLimited));
    }
}

#[test]
fn sliding_log_matches_a_weighted_reference_model() {
    use dezhban::retry::RandomSource;
    let clock = Fake::default();
    let limiter = RateLimiter::new(
        RateConfig {
            algorithm: Algorithm::SlidingLog { max_entries: 32 },
            limit: 12,
            burst: 12,
            period: ms(10),
            queue_capacity: 0,
            fifo: false,
        },
        Duration::ZERO,
    )
    .unwrap();
    let mut reference = Vec::<(u64, u32)>::new();
    let mut rng = SeededRandom::new(4545);
    let mut tick = 0;
    for _ in 0..2000 {
        tick += rng.next_u64() % 3;
        let weight = (rng.next_u64() % 5 + 1) as u32;
        clock.advance(ms(tick));
        reference.retain(|(time, _)| tick - time < 10);
        let sum: u32 = reference.iter().map(|(_, weight)| *weight).sum();
        let success = sum + weight <= 12;
        assert_eq!(
            limiter.try_acquire(Context::new(&clock), weight).is_ok(),
            success
        );
        if success {
            reference.push((tick, weight));
        }
    }
}

#[test]
fn bulkhead_high_contention_accounts_every_permit() {
    let clock = dezhban::StdClock::new();
    let bulkhead = Bulkhead::new(3, 10, true).unwrap();
    let concurrent = AtomicUsize::new(0);
    let completions = AtomicUsize::new(0);
    let barrier = Barrier::new(8);
    std::thread::scope(|scope| {
        for _ in 0..8 {
            scope.spawn(|| {
                barrier.wait();
                for _ in 0..200 {
                    let permit = bulkhead
                        .acquire(Context::new(&clock), 1, Duration::from_secs(5))
                        .unwrap();
                    assert!(concurrent.fetch_add(1, Ordering::SeqCst) < 3);
                    completions.fetch_add(1, Ordering::Relaxed);
                    concurrent.fetch_sub(1, Ordering::SeqCst);
                    drop(permit);
                }
            });
        }
    });
    assert_eq!(completions.load(Ordering::Relaxed), 1600);
    assert_eq!(bulkhead.in_flight(), Ok(0));
}

#[test]
fn adaptive_feedback_is_bounded_and_stable_under_oscillation() {
    let limiter = AdaptiveLimiter::new(AdaptiveConfig {
        minimum: 2,
        initial: 4,
        maximum: 8,
        samples: 8,
        cooldown: ms(20),
        target_latency: ms(5),
        queue_capacity: 0,
    })
    .unwrap();
    for i in 1..=200 {
        limiter.observe(ms(i), ms(1), i % 2 == 0, true).unwrap();
        assert!((2..=8).contains(&limiter.capacity().unwrap()));
    }
    assert_eq!(limiter.capacity(), Ok(2));
    for i in 201..=600 {
        limiter.observe(ms(i), ms(1), false, true).unwrap();
    }
    assert_eq!(limiter.capacity(), Ok(8));
}

#[test]
fn fallback_preserves_errors_across_layers_and_can_recover_results() {
    let clock = Fake::default();
    let first = Fallback::new(
        |result: &Outcome<u16, &str>, _: Context<'_>| result.is_err(),
        |_: Context<'_>| Err("first"),
    );
    let second = Fallback::new(
        |result: &Outcome<u16, &str>, _: Context<'_>| result.is_err(),
        |_: Context<'_>| Err("second"),
    );
    let p = Pipeline::builder().layer(second).layer(first).build();
    let outcome = p.execute(Context::new(&clock), &clock, |_| Err("primary"));
    assert!(
        matches!(outcome, Err(Error::FallbackChainFailed { fallback: "second", original })
        if matches!(*original, Error::FallbackFailed { original: Cause::Operation("primary"), fallback: "first" }))
    );
    let p = Pipeline::builder()
        .layer(Fallback::new(
            |result: &Outcome<u16, ()>, _: Context<'_>| *result == Ok(0),
            |_: Context<'_>| async { Ok(7) },
        ))
        .build();
    let mut work = pin!(p.execute_async(Context::new(&clock), &NoTimer, |_| async { Ok(0) }));
    assert_eq!(poll(work.as_mut(), Waker::noop()), Poll::Ready(Ok(7)));
}

fn hedge() -> Hedge {
    Hedge::new(HedgeConfig {
        max_attempts: 2,
        max_parallel: 2,
        delay: ms(10),
        duplicate_execution: DuplicateExecution::Allowed,
    })
    .unwrap()
}

#[test]
fn delayed_hedge_selects_winner_and_releases_losing_future() {
    struct Guard<'a>(&'a AtomicUsize);
    impl Drop for Guard<'_> {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }
    let clock = Fake::default();
    let dropped = AtomicUsize::new(0);
    let budget = CounterBudget::new(2);
    let drop_counter = &dropped;
    let p = Pipeline::builder().layer(hedge()).build();
    let mut work = pin!(p.execute_async(
        Context::new(&clock).with_budget(&budget),
        &clock,
        |ctx| async move {
            let attempt = ctx.hedge_attempt();
            if attempt == 1 {
                let _guard = Guard(drop_counter);
                pending::<()>().await;
            }
            Ok::<_, ()>(attempt)
        }
    ));
    assert!(poll(work.as_mut(), Waker::noop()).is_pending());
    assert_eq!(budget.remaining(), 1);
    clock.advance(ms(10));
    assert_eq!(poll(work.as_mut(), Waker::noop()), Poll::Ready(Ok(2)));
    assert_eq!(dropped.load(Ordering::Relaxed), 1);
    assert_eq!(budget.remaining(), 0);
}

#[cfg(feature = "threaded")]
#[test]
fn threaded_hedge_joins_losing_worker() {
    use dezhban::{StdClock, hedge::ThreadExecutor};
    let clock = StdClock::new();
    let count = AtomicUsize::new(0);
    let ctx = Context::new(&clock)
        .with_timeout(Duration::from_secs(2))
        .unwrap();
    let outcome = hedge().execute(ctx, &ThreadExecutor, |ctx| {
        if ctx.hedge_attempt() == 1 {
            while !ctx.is_cancelled() {
                std::thread::park_timeout(ms(1));
            }
            count.fetch_add(1, Ordering::Relaxed);
        }
        Ok::<_, ()>(ctx.hedge_attempt())
    });
    assert_eq!(outcome, Ok(2));
    assert_eq!(count.load(Ordering::Relaxed), 1);
}

#[test]
fn cache_ttl_and_lru_invalidation() {
    let cache = Cache::new(CacheConfig {
        capacity: 2,
        ttl: ms(10),
        single_flight: None,
    })
    .unwrap();
    cache.insert(CacheKey(1), Arc::new(1), ms(0)).unwrap();
    cache.insert(CacheKey(2), Arc::new(2), ms(0)).unwrap();
    assert_eq!(cache.get(CacheKey(1), ms(1)).unwrap().as_deref(), Some(&1));
    cache.insert(CacheKey(3), Arc::new(3), ms(2)).unwrap();
    assert_eq!(cache.get(CacheKey(2), ms(2)).unwrap(), None);
    assert_eq!(cache.get(CacheKey(1), ms(10)).unwrap(), None);
    assert!(cache.invalidate(CacheKey(3)).unwrap());
    assert_eq!(cache.stats().unwrap().evictions, 1);
    assert_eq!(cache.stats().unwrap().expirations, 1);
}

#[test]
fn cache_invalidation_fences_out_old_leader_and_wakes_follower() {
    let clock = Fake::default();
    let cache = Cache::new(CacheConfig {
        capacity: 1,
        ttl: ms(100),
        single_flight: Some(SingleFlight {
            keys: 1,
            waiters_per_key: 2,
            wait_timeout: ms(50),
        }),
    })
    .unwrap();
    let p = Pipeline::builder()
        .layer(cache.layer(|_| CacheKey(1), |_: &u32| true))
        .build();
    let go = AtomicUsize::new(0);
    let ctx = Context::new(&clock);
    let mut leader = Box::pin(p.execute_async(ctx, &clock, |_| {
        poll_fn(|_| {
            if go.load(Ordering::Relaxed) == 1 {
                Poll::Ready(Ok::<_, ()>(Arc::new(1)))
            } else {
                Poll::Pending
            }
        })
    }));
    let signals = Arc::new(Signals::default());
    let mut follower =
        Box::pin(p.execute_async(ctx, &clock, |_| async { Ok::<_, ()>(Arc::new(2)) }));
    assert!(poll(leader.as_mut(), Waker::noop()).is_pending());
    assert!(poll(follower.as_mut(), &signals.waker()).is_pending());
    assert!(cache.invalidate(CacheKey(1)).unwrap());
    assert!(signals.count() > 0);
    assert_eq!(
        poll(follower.as_mut(), Waker::noop()),
        Poll::Ready(Ok(Arc::new(2)))
    );
    go.store(1, Ordering::Relaxed);
    assert_eq!(
        poll(leader.as_mut(), Waker::noop()),
        Poll::Ready(Ok(Arc::new(1)))
    );
    assert_eq!(
        cache.get(CacheKey(1), clock.now()).unwrap().as_deref(),
        Some(&2)
    );
}

#[test]
fn cache_dropped_leader_releases_flight() {
    let clock = Fake::default();
    let cache = Cache::new(CacheConfig {
        capacity: 1,
        ttl: ms(10),
        single_flight: Some(SingleFlight {
            keys: 1,
            waiters_per_key: 1,
            wait_timeout: ms(30),
        }),
    })
    .unwrap();
    let p = Pipeline::builder()
        .layer(cache.layer(|_| CacheKey(1), |_: &u32| true))
        .build();
    let ctx = Context::new(&clock);
    let mut leader = Box::pin(p.execute_async(ctx, &clock, |_| pending::<Result<Arc<u32>, ()>>()));
    assert!(poll(leader.as_mut(), Waker::noop()).is_pending());
    drop(leader);
    assert_eq!(
        p.execute(ctx, &clock, |_| Ok::<_, ()>(Arc::new(4))),
        Ok(Arc::new(4))
    );
}

#[test]
fn dynamic_pipelines_and_metrics() {
    let clock = Fake::default();
    let metrics = Metrics::default();
    let mut sync = DynamicPipeline::new(Some("sync"));
    sync.push(Timeout::after(ms(50)));
    sync.push(retry(2));
    let ctx = Context::new(&clock).with_events(&metrics);
    assert_eq!(
        sync.execute(ctx, &StdSleeper, |ctx| Ok::<_, ()>(ctx.name())),
        Ok(Some("sync"))
    );
    let mut asynchronous = DynamicAsyncPipeline::new(Some("async"));
    asynchronous.push(Timeout::after(ms(50)));
    let mut work = pin!(asynchronous.execute(ctx, &clock, |_| async { Ok::<_, ()>(10) }));
    assert_eq!(poll(work.as_mut(), Waker::noop()), Poll::Ready(Ok(10)));
    let p = Pipeline::builder().layer(retry(2)).build();
    assert_eq!(
        p.execute(ctx, &clock, |ctx| if ctx.attempt() == 1 {
            Err(1)
        } else {
            Ok(2)
        }),
        Ok(2)
    );
    assert_eq!(metrics.snapshot().successes, 3);
    assert_eq!(metrics.snapshot().retries, 1);
}

#[test]
fn spurious_timer_poll_does_not_finish_a_wait() {
    let clock = Fake::default();
    let mut timer = pin!(clock.sleep_until(ms(20)));
    for _ in 0..32 {
        assert!(poll(Pin::as_mut(&mut timer), Waker::noop()).is_pending());
    }
    assert_eq!(clock.waiters(), 1);
    clock.advance(ms(20));
    assert_eq!(poll(timer.as_mut(), Waker::noop()), Poll::Ready(()));
}

#[test]
fn single_flight_followers_share_the_same_successful_value() {
    let clock = Fake::default();
    let cache = Cache::new(CacheConfig {
        capacity: 1,
        ttl: ms(10),
        single_flight: Some(SingleFlight {
            keys: 1,
            waiters_per_key: 2,
            wait_timeout: ms(30),
        }),
    })
    .unwrap();
    let pipeline = Pipeline::builder()
        .layer(cache.layer(|_| CacheKey(1), |_: &u32| true))
        .build();
    let context = Context::new(&clock);
    let value = Arc::new(17);
    let ready = AtomicUsize::new(0);
    let mut leader = pin!(pipeline.execute_async(context, &clock, |_| poll_fn(|_| {
        if ready.load(Ordering::Relaxed) == 1 {
            Poll::Ready(Ok::<_, ()>(value.clone()))
        } else {
            Poll::Pending
        }
    })));
    let mut follower = pin!(pipeline.execute_async(context, &clock, |_| async {
        panic!("a successful fill must satisfy the follower")
    }));
    assert!(poll(leader.as_mut(), Waker::noop()).is_pending());
    assert!(poll(follower.as_mut(), Waker::noop()).is_pending());
    ready.store(1, Ordering::Relaxed);
    assert_eq!(
        poll(leader.as_mut(), Waker::noop()),
        Poll::Ready(Ok(value.clone()))
    );
    let Poll::Ready(Ok::<_, Error<Arc<u32>, ()>>(shared)) = poll(follower.as_mut(), Waker::noop())
    else {
        panic!("follower did not complete");
    };
    assert!(Arc::ptr_eq(&value, &shared));
    assert_eq!(cache.stats().unwrap().coalesced, 1);
}

#[test]
fn breaker_concurrent_resets_fence_active_operations() {
    let clock = Fake::default();
    let breaker = breaker(Window::Count(4));
    let context = Context::new(&clock);
    let barrier = Barrier::new(2);
    std::thread::scope(|scope| {
        scope.spawn(|| {
            let pipeline = Pipeline::builder().layer(breaker.layer()).build();
            for _ in 0..100 {
                let result = pipeline.execute(context, &clock, |_| {
                    barrier.wait();
                    barrier.wait();
                    Err::<(), _>(7)
                });
                assert_eq!(result, Err(Error::Operation(7)));
            }
        });
        for _ in 0..100 {
            barrier.wait();
            breaker.reset(context).unwrap();
            barrier.wait();
        }
    });
    assert_eq!(breaker.state().unwrap(), dezhban::CircuitState::Closed);
}
