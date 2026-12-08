use crate::{Context, Stop};
use core::{
    future::{Future, poll_fn},
    pin::pin,
    task::Poll,
    time::Duration,
};

/// A monotonic timestamp source. Timestamps from different instances may use different origins.
pub trait Clock: Sync {
    fn now(&self) -> Duration;
}

/// A timer paired with the clock used to create its deadlines.
pub trait AsyncTimer {
    /// Wake at or after the absolute deadline. Release the timer registration when dropped.
    fn sleep_until(&self, deadline: Duration) -> impl Future<Output = ()> + '_;
}

/// Wait for a deadline in the clock domain of the supplied context.
pub trait Sleeper {
    fn sleep_until(&self, context: Context<'_>, deadline: Duration);
}

/// Timer for pipelines that never request timed async waiting.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoTimer;

impl AsyncTimer for NoTimer {
    fn sleep_until(&self, _: Duration) -> impl Future<Output = ()> {
        core::future::pending()
    }
}

/// A process-local clock anchored to an opaque monotonic timestamp.
#[cfg(feature = "std")]
#[derive(Debug, Clone)]
pub struct StdClock(std::time::Instant);

#[cfg(feature = "std")]
impl Default for StdClock {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(feature = "std")]
impl StdClock {
    pub fn new() -> Self {
        Self(std::time::Instant::now())
    }
}

#[cfg(feature = "std")]
impl Clock for StdClock {
    fn now(&self) -> Duration {
        self.0.elapsed()
    }
}

/// Blocking adapter using a condition variable when a standard cancellation token is present.
#[cfg(feature = "std")]
#[derive(Clone, Copy, Debug, Default)]
pub struct StdSleeper;

#[cfg(feature = "std")]
impl Sleeper for StdSleeper {
    fn sleep_until(&self, context: Context<'_>, deadline: Duration) {
        let duration = deadline.saturating_sub(context.now());
        if let Some(token) = context.token() {
            token.wait_for(duration.min(Duration::from_secs(60)));
        } else {
            // Periodic checkpoints allow a caller-provided, non-wakeable signal.
            let maximum = if context.has_signal() {
                Duration::from_millis(50)
            } else {
                Duration::from_secs(60)
            };
            std::thread::sleep(duration.min(maximum));
        }
    }
}

pub(crate) fn sleep_blocking(
    context: Context<'_>,
    sleeper: &impl Sleeper,
    until: Duration,
) -> Result<(), Stop> {
    loop {
        context.check()?;
        if context.now() >= until {
            return Ok(());
        }
        sleeper.sleep_until(context, context.deadline().map_or(until, |d| d.min(until)));
    }
}

pub(crate) async fn sleep_async(
    context: Context<'_>,
    timer: &impl AsyncTimer,
    until: Duration,
) -> Result<(), Stop> {
    if context.now() >= until {
        return context.check();
    }
    interruptible(context, timer, timer.sleep_until(until)).await
}

pub(crate) async fn interruptible<F: Future>(
    context: Context<'_>,
    timer: &impl AsyncTimer,
    work: F,
) -> Result<F::Output, Stop> {
    race(context, timer, work, true).await
}

#[cfg(feature = "std")]
pub(crate) async fn interrupt_before_ready<F: Future>(
    context: Context<'_>,
    timer: &impl AsyncTimer,
    work: F,
) -> Result<F::Output, Stop> {
    race(context, timer, work, false).await
}

async fn race<F: Future>(
    context: Context<'_>,
    timer: &impl AsyncTimer,
    work: F,
    check_after_poll: bool,
) -> Result<F::Output, Stop> {
    context.check()?;
    let mut work = pin!(work);
    let mut cancellation = pin!(context.cancelled());
    let mut deadline = pin!(async {
        if let Some(deadline) = context.deadline() {
            timer.sleep_until(deadline).await;
        } else {
            core::future::pending::<()>().await;
        }
    });
    poll_fn(|cx| {
        if let Err(stop) = context.check() {
            return Poll::Ready(Err(stop));
        }
        if let Poll::Ready(result) = cancellation.as_mut().poll(cx) {
            return Poll::Ready(Err(result.err().unwrap_or(Stop::Cancelled)));
        }
        if deadline.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Err(if context.is_cancelled() {
                Stop::Cancelled
            } else {
                Stop::Timeout
            }));
        }
        let result = work.as_mut().poll(cx);
        if check_after_poll || result.is_pending() {
            if let Err(stop) = context.check() {
                return Poll::Ready(Err(stop));
            }
        }
        result.map(Ok)
    })
    .await
}
