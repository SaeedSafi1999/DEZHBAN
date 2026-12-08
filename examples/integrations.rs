#![forbid(unsafe_code)]

use dezhban::{
    Context, Pipeline, StdClock, StdSleeper,
    breaker::{BreakerConfig, CircuitBreaker},
    bulkhead::Bulkhead,
    fallback::Fallback,
    retry::{Backoff, Jitter, Retry, RetryConfig},
    timeout::Timeout,
};
use std::time::Duration;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ServiceError {
    Unavailable,
}

fn request_inventory(attempt: Context<'_>) -> Result<u16, ServiceError> {
    if attempt.attempt() == 1 {
        Err(ServiceError::Unavailable)
    } else {
        Ok(12)
    }
}

fn lookup_database(_: Context<'_>) -> Result<u16, ServiceError> {
    Err(ServiceError::Unavailable)
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let clock = StdClock::new();
    let context = Context::new(&clock);
    let work_limit = Bulkhead::new(8, 0, true)?;
    let breaker = CircuitBreaker::new(BreakerConfig::default())?;
    let request = Pipeline::builder()
        .named("http.inventory")
        .layer(Timeout::after(Duration::from_secs(2)))
        .layer(retry()?)
        .layer(breaker.layer())
        .layer(work_limit.layer(1, Duration::ZERO))
        .build();
    assert_eq!(
        request.execute(context, &StdSleeper, request_inventory),
        Ok(12)
    );

    let fetch_or_default = Pipeline::builder()
        .named("db.inventory")
        .layer(Fallback::new(
            |outcome: &dezhban::Outcome<u16, ServiceError>, _: Context<'_>| outcome.is_err(),
            |_: Context<'_>| Ok(0),
        ))
        .build();
    assert_eq!(
        fetch_or_default.execute(context, &StdSleeper, lookup_database),
        Ok(0)
    );

    let background = Pipeline::builder()
        .named("daily.reconcile")
        .layer(retry()?)
        .build();
    let report = background.execute(context, &StdSleeper, |_| {
        Ok::<_, ServiceError>("reconciled")
    });
    assert_eq!(report, Ok("reconciled"));
    Ok(())
}

fn retry() -> Result<Retry, dezhban::ConfigError> {
    Retry::new(RetryConfig {
        backoff: Backoff::Fixed(Duration::from_millis(1)),
        jitter: Jitter::None,
        ..RetryConfig::default()
    })
}
