#![forbid(unsafe_code)]

use dezhban::{
    Context, NoTimer, Pipeline, StdClock,
    bulkhead::Bulkhead,
    retry::{Backoff, Jitter, Retry, RetryConfig},
};
use std::{
    future::Future,
    pin::pin,
    sync::Arc,
    task::{Context as TaskContext, Poll, Wake, Waker},
    thread,
    time::Duration,
};

struct Unpark(thread::Thread);
impl Wake for Unpark {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }
}

fn block_on<F: Future>(task: F) -> F::Output {
    let waker = Waker::from(Arc::new(Unpark(thread::current())));
    let mut task = pin!(task);
    loop {
        match task.as_mut().poll(&mut TaskContext::from_waker(&waker)) {
            Poll::Ready(value) => return value,
            Poll::Pending => thread::park(),
        }
    }
}

fn main() -> Result<(), dezhban::ConfigError> {
    let clock = StdClock::new();
    let bulkhead = Bulkhead::new(32, 0, true)?;
    let pipeline = Pipeline::builder()
        .named("profile.service")
        .layer(retry()?)
        .layer(bulkhead.layer(1, Duration::ZERO))
        .build();
    // Both layers use immediate admission or zero-delay retries here.
    let response =
        block_on(
            pipeline.execute_async(Context::new(&clock), &NoTimer, |ctx| async move {
                if ctx.attempt() == 1 {
                    Err("service unavailable")
                } else {
                    Ok("active")
                }
            }),
        );
    assert_eq!(response, Ok("active"));
    Ok(())
}

fn retry() -> Result<Retry, dezhban::ConfigError> {
    Retry::new(RetryConfig {
        backoff: Backoff::Fixed(Duration::ZERO),
        jitter: Jitter::None,
        ..RetryConfig::default()
    })
}
