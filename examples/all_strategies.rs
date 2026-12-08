#![forbid(unsafe_code)]

//! Walk through every resilience policy with mock inventory requests.

use dezhban::{
    AsyncTimer, CancellationToken, CircuitState, Clock, Context, CounterBudget, Error, Metrics,
    Outcome, Pipeline, Sleeper, Stop, Strategy, When,
    breaker::{BreakerConfig, CircuitBreaker, Window},
    bulkhead::{AdaptiveConfig, AdaptiveLimiter, ConcurrencyLimiter},
    cache::{Cache, CacheConfig, CacheKey, SingleFlight},
    dynamic::{DynamicAsyncPipeline, DynamicPipeline},
    fallback::Fallback,
    hedge::{DuplicateExecution, Hedge, HedgeConfig},
    rate_limit::{Algorithm, RateConfig, RateLimiter},
    retry::{Backoff, Jitter, Retry, RetryConfig},
    timeout::Timeout,
};
use std::{
    cell::Cell,
    error::Error as StdError,
    future::{Future, pending, poll_fn},
    pin::pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context as TaskContext, Poll, Wake, Waker},
    time::Duration,
};

type DemoResult = Result<(), Box<dyn StdError>>;

const fn ms(value: u64) -> Duration {
    Duration::from_millis(value)
}

fn main() -> DemoResult {
    let runtime = DemoRuntime::default();
    let metrics = Metrics::default();
    let context = Context::new(&runtime.clock).with_events(&metrics);

    println!("dezhban resilience walkthrough");
    retry_timeout_and_budgets(context, &runtime)?;
    circuit_breakers(context, &runtime)?;
    rate_limits(context, &runtime)?;
    concurrency_limits(context, &runtime)?;
    fallback_and_custom_layer(context, &runtime);
    asynchronous_policies(context, &runtime)?;
    cache_and_single_flight(context, &runtime)?;

    println!("Metrics: {:?}", metrics.snapshot());
    println!("All strategy demonstrations passed.");
    Ok(())
}

fn retry_timeout_and_budgets(context: Context<'_>, runtime: &DemoRuntime) -> DemoResult {
    let execution_budget = CounterBudget::new(2);
    let retry_budget = CounterBudget::new(1);
    let deadline = context.now() + ms(100);
    let context = context
        .with_deadline(deadline)
        .with_budget(&execution_budget)
        .with_retry_budget(&retry_budget);
    let pipeline = Pipeline::builder()
        .named("inventory.retry")
        .layer(Timeout::after(ms(50)))
        .layer(Retry::new(RetryConfig {
            max_attempts: 3,
            backoff: Backoff::Fixed(ms(5)),
            jitter: Jitter::None,
            ..RetryConfig::default()
        })?)
        .layer(Timeout::after(ms(15)))
        .build();

    let result = pipeline.execute(context, runtime, |attempt| {
        assert!(attempt.deadline().is_some_and(|time| time <= deadline));
        match attempt.attempt() {
            1 => Err("temporary inventory outage"),
            _ => Ok(12),
        }
    });
    assert_eq!(result, Ok(12));
    assert_eq!(
        (execution_budget.remaining(), retry_budget.remaining()),
        (0, 0)
    );
    assert_eq!(
        pipeline.execute(context, runtime, |_| Ok::<_, &str>(12)),
        Err(Stop::BudgetExhausted.into())
    );

    let no_retries = CounterBudget::new(0);
    let result = pipeline.execute(
        Context::new(&runtime.clock).with_retry_budget(&no_retries),
        runtime,
        |_| Err::<u32, _>("temporary inventory outage"),
    );
    assert_eq!(result, Err(Stop::RetryBudgetExhausted.into()));
    println!(
        "Retry + nested deadlines: retry recovered the request; execution and retry budgets rejected excess work"
    );
    Ok(())
}

fn circuit_breakers(context: Context<'_>, runtime: &DemoRuntime) -> DemoResult {
    for window in [
        Window::Count(4),
        Window::Time {
            buckets: 4,
            resolution: ms(10),
        },
    ] {
        let breaker = CircuitBreaker::new(BreakerConfig {
            window,
            minimum_throughput: 1,
            failure_count: Some(1),
            failure_ratio: None,
            break_duration: ms(10),
            half_open_probes: 1,
            ..BreakerConfig::default()
        })?;
        let pipeline = Pipeline::builder().layer(breaker.layer()).build();
        assert_eq!(
            pipeline.execute(context, runtime, |_| Err::<u32, _>("service down")),
            Err(Error::Operation("service down"))
        );
        assert_eq!(breaker.state()?, CircuitState::Open);
        assert_eq!(
            pipeline.execute(context, runtime, |_| Ok::<_, &str>(12)),
            Err(Stop::CircuitOpen.into())
        );
        runtime.advance_to(context.now() + ms(10));
        assert_eq!(
            pipeline.execute(context, runtime, |_| Ok::<_, &str>(12)),
            Ok(12)
        );
        assert_eq!(breaker.state()?, CircuitState::Closed);

        breaker.isolate(context)?;
        assert_eq!(breaker.state()?, CircuitState::Isolated);
        breaker.reset(context)?;
        assert_eq!(breaker.state()?, CircuitState::Closed);
        println!(
            "Circuit breaker {window:?}: opened, recovered through a probe, isolated, and reset"
        );
    }
    Ok(())
}

fn rate_limits(context: Context<'_>, runtime: &DemoRuntime) -> DemoResult {
    for algorithm in [
        Algorithm::TokenBucket,
        Algorithm::LeakyBucket,
        Algorithm::FixedWindow,
        Algorithm::SlidingCounter,
        Algorithm::SlidingLog { max_entries: 4 },
    ] {
        let limiter = RateLimiter::new(
            RateConfig {
                algorithm,
                limit: 2,
                burst: 2,
                period: ms(10),
                queue_capacity: 2,
                fifo: true,
            },
            context.now(),
        )?;
        let pipeline = Pipeline::builder()
            .layer(limiter.layer(2, Duration::ZERO))
            .build();
        assert_eq!(
            pipeline.execute(context, runtime, |_| Ok::<_, &str>(12)),
            Ok(12)
        );
        assert_eq!(
            pipeline.execute(context, runtime, |_| Ok::<_, &str>(12)),
            Err(Stop::RateLimited.into())
        );
        runtime.advance_to(context.now() + ms(20));
        limiter.try_acquire(context, 1)?;
        println!("Rate limiter {algorithm:?}: admitted, throttled, and replenished");
    }
    Ok(())
}

fn concurrency_limits(context: Context<'_>, runtime: &DemoRuntime) -> DemoResult {
    // ConcurrencyLimiter is the weighted Bulkhead. A zero queue timeout sheds load.
    let bulkhead = ConcurrencyLimiter::new(2, 1, true)?;
    let pipeline = Pipeline::builder()
        .layer(bulkhead.layer(1, Duration::ZERO))
        .build();
    let permit = bulkhead.try_acquire(context, 2)?;
    assert_eq!(
        pipeline.execute(context, runtime, |_| Ok::<_, &str>(12)),
        Err(Stop::BulkheadRejected.into())
    );
    drop(permit);
    assert_eq!(
        pipeline.execute(context, runtime, |_| Ok::<_, &str>(12)),
        Ok(12)
    );
    println!(
        "Bulkhead / concurrency limiter: shed load at capacity, then recovered after permit release"
    );

    let adaptive = AdaptiveLimiter::new(AdaptiveConfig {
        minimum: 1,
        initial: 2,
        maximum: 4,
        samples: 1,
        cooldown: ms(1),
        target_latency: ms(5),
        queue_capacity: 0,
    })?;
    let pipeline = Pipeline::builder()
        .layer(adaptive.layer(2, Duration::ZERO))
        .build();
    let before = adaptive.capacity()?;
    assert_eq!(
        pipeline.execute(context, runtime, |_| {
            runtime.advance_to(context.now() + ms(10));
            Ok::<_, &str>(12)
        }),
        Ok(12)
    );
    let after = adaptive.capacity()?;
    assert!(after < before);
    println!("Adaptive concurrency: capacity fell from {before} to {after} after a slow request");
    Ok(())
}

struct RequireDeadline;

impl<T, E> Strategy<T, E> for RequireDeadline {
    fn run<'a>(
        &self,
        context: Context<'a>,
        _: &impl Sleeper,
        next: impl Fn(Context<'a>) -> Outcome<T, E>,
    ) -> Outcome<T, E> {
        if context.deadline().is_none() {
            return Err(Stop::Timeout.into());
        }
        next(context)
    }
}

fn fallback_and_custom_layer(context: Context<'_>, runtime: &DemoRuntime) {
    let mut pipeline = DynamicPipeline::new(Some("inventory.fallback"));
    pipeline.push(Timeout::after(ms(50)));
    pipeline.push(When(RequireDeadline, |ctx: Context<'_>| {
        ctx.name() == Some("inventory.fallback")
    }));
    pipeline.push(Fallback::new(
        |result: &Outcome<u32, &str>, _: Context<'_>| result.is_err(),
        |_: Context<'_>| Ok(7),
    ));
    let result = pipeline.execute(context, runtime, |_| Err("inventory offline"));
    assert_eq!(result, Ok(7));
    println!("Dynamic pipeline + conditional custom layer + fallback: {result:?}");
}

fn asynchronous_policies(context: Context<'_>, runtime: &DemoRuntime) -> DemoResult {
    let mut timed = DynamicAsyncPipeline::new(Some("inventory.timeout"));
    timed.push(Timeout::after(ms(10)));
    let result = runtime.run(timed.execute(context, runtime, |_| pending::<Result<u32, &str>>()));
    assert_eq!(result, Err(Stop::Timeout.into()));

    let token = CancellationToken::new();
    let pipeline = Pipeline::builder().named("inventory.cancel").build();
    let work = pipeline.execute_async(context.with_cancellation(&token), runtime, |_| {
        pending::<Result<u32, &str>>()
    });
    let cancel = async {
        AsyncTimer::sleep_until(runtime, context.now() + ms(5)).await;
        token.cancel();
    };
    let (result, ()) = runtime.run(together(work, cancel));
    assert_eq!(result, Err(Stop::Cancelled.into()));
    println!("Async timeout and cooperative cancellation: both stopped their pending work");

    let hedge = Hedge::new(HedgeConfig {
        max_attempts: 2,
        max_parallel: 2,
        delay: ms(5),
        duplicate_execution: DuplicateExecution::Allowed,
    })?;
    let pipeline = Pipeline::builder()
        .named("inventory.hedge")
        .layer(hedge)
        .build();
    let result = runtime.run(pipeline.execute_async(context, runtime, |ctx| async move {
        if ctx.hedge_attempt() == 1 {
            pending::<()>().await;
        }
        Ok::<_, &str>(ctx.hedge_attempt())
    }));
    assert_eq!(result, Ok(2));
    println!("Async hedging: attempt 2 won and dropped the slow attempt");

    #[cfg(feature = "threaded")]
    {
        use dezhban::{StdClock, hedge::ThreadExecutor};

        let clock = StdClock::new();
        let hedge = Hedge::new(HedgeConfig {
            max_attempts: 2,
            max_parallel: 2,
            delay: Duration::ZERO,
            duplicate_execution: DuplicateExecution::Allowed,
        })?;
        let result = hedge.execute(Context::new(&clock), &ThreadExecutor, |ctx| {
            if ctx.hedge_attempt() == 1 {
                Err("primary unavailable")
            } else {
                Ok(ctx.hedge_attempt())
            }
        });
        assert_eq!(result, Ok(2));
        println!("Scoped synchronous hedging: backup attempt succeeded");
    }
    Ok(())
}

fn cache_and_single_flight(context: Context<'_>, runtime: &DemoRuntime) -> DemoResult {
    let cache = Cache::new(CacheConfig {
        capacity: 1,
        ttl: ms(50),
        single_flight: Some(SingleFlight {
            keys: 1,
            waiters_per_key: 2,
            wait_timeout: ms(30),
        }),
    })?;
    let key = CacheKey(12);
    let pipeline = Pipeline::builder()
        .layer(cache.layer(|_| key, |_: &u32| true))
        .build();
    let loads = Cell::new(0);
    let load = |ctx: Context<'_>| {
        loads.set(loads.get() + 1);
        let deadline = ctx.now() + ms(5);
        async move {
            AsyncTimer::sleep_until(runtime, deadline).await;
            Ok::<_, &str>(Arc::new(12))
        }
    };
    let first = pipeline.execute_async(context, runtime, load);
    let second = pipeline.execute_async(context, runtime, load);
    let (first, second) = runtime.run(together(first, second));
    assert!(Arc::ptr_eq(
        &first.expect("first cache read"),
        &second.expect("second cache read")
    ));
    assert_eq!(loads.get(), 1);
    assert_eq!(cache.stats()?.coalesced, 1);
    let hit: Outcome<Arc<u32>, &str> = pipeline.execute(context, runtime, |_| {
        panic!("a cache hit must skip the inventory request")
    });
    assert_eq!(hit.as_deref(), Ok(&12));

    let replacement = CacheKey(13);
    cache.insert(replacement, Arc::new(13), context.now())?;
    assert_eq!(cache.get(key, context.now())?, None);
    runtime.advance_to(context.now() + ms(50));
    assert_eq!(cache.get(replacement, context.now())?, None);
    println!(
        "TTL / LRU cache: two requests shared one load, an old key was evicted, and the replacement expired"
    );
    Ok(())
}

async fn together<A: Future, B: Future>(first: A, second: B) -> (A::Output, B::Output) {
    let mut first = pin!(first);
    let mut second = pin!(second);
    let mut first_value = None;
    let mut second_value = None;
    poll_fn(|cx| {
        if first_value.is_none() {
            if let Poll::Ready(value) = first.as_mut().poll(cx) {
                first_value = Some(value);
            }
        }
        if second_value.is_none() {
            if let Poll::Ready(value) = second.as_mut().poll(cx) {
                second_value = Some(value);
            }
        }
        if first_value.is_some() && second_value.is_some() {
            Poll::Ready((first_value.take().unwrap(), second_value.take().unwrap()))
        } else {
            Poll::Pending
        }
    })
    .await
}

// The example drives a simulated clock to the next registered deadline after each
// pending poll. This keeps timeout, hedging, and cache tests reproducible.
#[derive(Default)]
struct DemoClock(Mutex<Duration>);

impl Clock for DemoClock {
    fn now(&self) -> Duration {
        *self.0.lock().unwrap()
    }
}

#[derive(Default)]
struct DemoRuntime {
    clock: DemoClock,
    next_deadline: Cell<Option<Duration>>,
}

impl DemoRuntime {
    fn advance_to(&self, deadline: Duration) {
        let mut now = self.clock.0.lock().unwrap();
        *now = (*now).max(deadline);
    }

    fn run<F: Future>(&self, future: F) -> F::Output {
        let mut future = pin!(future);
        let notification = Arc::new(DemoWake(AtomicBool::new(false)));
        let waker = Waker::from(notification.clone());
        loop {
            self.next_deadline.set(None);
            match future.as_mut().poll(&mut TaskContext::from_waker(&waker)) {
                Poll::Ready(value) => return value,
                Poll::Pending if notification.0.swap(false, Ordering::Relaxed) => {}
                Poll::Pending => self.advance_to(
                    self.next_deadline
                        .get()
                        .expect("demo work must have a timer"),
                ),
            }
        }
    }
}

struct DemoWake(AtomicBool);

impl Wake for DemoWake {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::Relaxed);
    }
}

impl Sleeper for DemoRuntime {
    fn sleep_until(&self, _: Context<'_>, deadline: Duration) {
        self.advance_to(deadline);
    }
}

impl AsyncTimer for DemoRuntime {
    async fn sleep_until(&self, deadline: Duration) {
        poll_fn(|_| {
            if self.clock.now() >= deadline {
                return Poll::Ready(());
            }
            self.next_deadline.set(Some(
                self.next_deadline
                    .get()
                    .map_or(deadline, |next| next.min(deadline)),
            ));
            Poll::Pending
        })
        .await
    }
}
