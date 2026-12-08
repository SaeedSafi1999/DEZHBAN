#![forbid(unsafe_code)]

//! Compare timeout ordering and watch a circuit breaker stop retries.

use dezhban::{
    CircuitState, Clock, Context, Error, Pipeline, Sleeper, Stop,
    breaker::{BreakerConfig, CircuitBreaker, Window},
    retry::{Backoff, Jitter, Retry, RetryConfig},
    timeout::Timeout,
};
use std::{cell::Cell, sync::Mutex, time::Duration};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    compare_timeouts()?;
    trip_the_breaker()?;
    Ok(())
}

fn compare_timeouts() -> Result<(), dezhban::ConfigError> {
    let timeout = Timeout::after(Duration::from_millis(60));
    let total = Pipeline::builder().layer(timeout).layer(retry(2)?).build();
    let per_attempt = Pipeline::builder().layer(retry(2)?).layer(timeout).build();

    // Each run starts at zero. Both attempts take 40 ms with 10 ms between them.
    let time = SimulatedTime::default();
    let total_result = total.execute(Context::new(&time), &time, |ctx| inventory(ctx, &time));
    assert_eq!(total_result, Err(Stop::Timeout.into()));

    let time = SimulatedTime::default();
    let stock = per_attempt.execute(Context::new(&time), &time, |ctx| inventory(ctx, &time));
    assert_eq!(stock, Ok(12));

    println!("60 ms total deadline: {total_result:?}");
    println!(
        "60 ms per attempt: {stock:?}, finished after {:?}",
        time.now()
    );
    Ok(())
}

fn inventory(context: Context<'_>, time: &SimulatedTime) -> Result<u16, &'static str> {
    time.advance(Duration::from_millis(40));
    if context.attempt() == 1 {
        Err("temporary inventory outage")
    } else {
        Ok(12)
    }
}

fn trip_the_breaker() -> Result<(), Box<dyn std::error::Error>> {
    let time = SimulatedTime::default();
    let context = Context::new(&time);
    let break_duration = Duration::from_secs(1);
    let breaker = CircuitBreaker::new(BreakerConfig {
        window: Window::Count(4),
        minimum_throughput: 2,
        failure_count: Some(2),
        failure_ratio: None,
        break_duration,
        half_open_probes: 1,
        ..BreakerConfig::default()
    })?;
    let request = Pipeline::builder()
        .layer(Timeout::after(Duration::from_millis(100)))
        .layer(retry(3)?)
        .layer(breaker.layer())
        .build();

    let calls = Cell::new(0);
    let outcome = request.execute(context, &time, |_| {
        calls.set(calls.get() + 1);
        Err::<u16, _>("service unavailable")
    });
    assert_eq!(outcome, Err(Error::Stopped(Stop::CircuitOpen)));
    assert_eq!(calls.get(), 2);
    println!("Breaker opened after {} calls: {outcome:?}", calls.get());

    time.advance(break_duration);
    let probe = request.execute(context, &time, |_| Ok::<_, &str>(12));
    assert_eq!(probe, Ok(12));
    assert_eq!(breaker.state()?, CircuitState::Closed);
    println!("Recovery probe: {probe:?}, breaker closed");
    Ok(())
}

fn retry(max_attempts: u32) -> Result<Retry, dezhban::ConfigError> {
    Retry::new(RetryConfig {
        max_attempts,
        backoff: Backoff::Fixed(Duration::from_millis(10)),
        jitter: Jitter::None,
        ..RetryConfig::default()
    })
}

#[derive(Default)]
struct SimulatedTime(Mutex<Duration>);

impl SimulatedTime {
    fn advance(&self, duration: Duration) {
        *self.0.lock().unwrap() += duration;
    }
}

impl Clock for SimulatedTime {
    fn now(&self) -> Duration {
        *self.0.lock().unwrap()
    }
}

impl Sleeper for SimulatedTime {
    fn sleep_until(&self, _: Context<'_>, deadline: Duration) {
        let mut now = self.0.lock().unwrap();
        *now = (*now).max(deadline);
    }
}
