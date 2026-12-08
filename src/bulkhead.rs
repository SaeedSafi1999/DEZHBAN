//! Weighted concurrency limits, load shedding, and bounded adaptive admission.

use crate::{
    AsyncStrategy, AsyncTimer, ConfigError, Context, Outcome, Sleeper, Stop, Strategy,
    admission::{Admission, Gate},
};
use core::{future::Future, time::Duration};

struct State {
    capacity: u32,
    used: u32,
}
type Check = fn(&mut State, Duration, u32) -> Result<Admission, Stop>;

const ADMIT: Check = |state, _, weight| {
    if weight > state.capacity.saturating_sub(state.used) {
        return Ok(Admission::Wait(None));
    }
    state.used += weight;
    Ok(Admission::Granted)
};
const POSSIBLE: fn(&State, u32) -> bool = |state, weight| weight <= state.capacity;

/// Bounded weighted admission. Setting queue capacity to zero enables immediate load shedding.
pub struct Bulkhead {
    gate: Gate<State>,
}

impl Bulkhead {
    pub fn new(capacity: u32, queue_capacity: usize, fifo: bool) -> Result<Self, ConfigError> {
        if capacity == 0 {
            return Err(ConfigError("bulkhead capacity must be positive"));
        }
        Ok(Self {
            gate: Gate::new(
                State { capacity, used: 0 },
                queue_capacity,
                fifo,
                Stop::BulkheadRejected,
            ),
        })
    }

    /// Set concurrency for new admissions. Existing permits retain their weights.
    pub fn set_capacity(&self, capacity: u32) -> Result<(), Stop> {
        if capacity == 0 {
            return Err(ConfigError("bulkhead capacity must be positive").into());
        }
        self.gate.update(|state| state.capacity = capacity)
    }

    pub fn in_flight(&self) -> Result<u32, Stop> {
        self.gate.read(|state| state.used)
    }
    pub fn capacity(&self) -> Result<u32, Stop> {
        self.gate.read(|state| state.capacity)
    }

    /// Reserve a weighted permit immediately, respecting the configured queue ordering.
    pub fn try_acquire(&self, context: Context<'_>, weight: u32) -> Result<Permit<'_>, Stop> {
        self.gate.try_take(context, weight, &ADMIT)?;
        Ok(Permit {
            bulkhead: self,
            weight,
        })
    }

    /// Block for a weighted permit for at most the configured queue time or context deadline.
    pub fn acquire(
        &self,
        context: Context<'_>,
        weight: u32,
        queue_timeout: Duration,
    ) -> Result<Permit<'_>, Stop> {
        self.gate
            .take_blocking(context, weight, queue_timeout, &ADMIT, &POSSIBLE)?;
        Ok(Permit {
            bulkhead: self,
            weight,
        })
    }

    /// Await a permit and release the queue registration if this future is dropped.
    pub async fn acquire_async(
        &self,
        context: Context<'_>,
        timer: &impl AsyncTimer,
        weight: u32,
        queue_timeout: Duration,
    ) -> Result<Permit<'_>, Stop> {
        self.gate
            .take_async(context, timer, weight, queue_timeout, &ADMIT, &POSSIBLE)
            .await?;
        Ok(Permit {
            bulkhead: self,
            weight,
        })
    }

    /// Build a pipeline layer over this shared limiter.
    pub fn layer(&self, weight: u32, queue_timeout: Duration) -> Limit<'_> {
        Limit {
            bulkhead: self,
            weight,
            queue_timeout,
        }
    }
}

/// A bulkhead is also a concurrency limiter.
pub type ConcurrencyLimiter = Bulkhead;

/// Weighted permit returned to the bulkhead on drop.
#[must_use]
pub struct Permit<'a> {
    bulkhead: &'a Bulkhead,
    weight: u32,
}

impl Drop for Permit<'_> {
    fn drop(&mut self) {
        self.bulkhead
            .gate
            .release(|state| state.used -= self.weight);
    }
}

/// A weighted concurrency admission layer. A zero queue timeout performs load shedding.
pub struct Limit<'a> {
    bulkhead: &'a Bulkhead,
    weight: u32,
    queue_timeout: Duration,
}

impl<T, E> Strategy<T, E> for Limit<'_> {
    fn run<'a>(
        &self,
        context: Context<'a>,
        _: &impl Sleeper,
        next: impl Fn(Context<'a>) -> Outcome<T, E>,
    ) -> Outcome<T, E> {
        let _permit = self
            .bulkhead
            .acquire(context, self.weight, self.queue_timeout)?;
        next(context)
    }
}

impl<T, E> AsyncStrategy<T, E> for Limit<'_> {
    async fn run_async<'a, F, Fut>(
        &self,
        context: Context<'a>,
        timer: &impl AsyncTimer,
        next: F,
    ) -> Outcome<T, E>
    where
        F: Fn(Context<'a>) -> Fut,
        Fut: Future<Output = Outcome<T, E>>,
    {
        let _permit = self
            .bulkhead
            .acquire_async(context, timer, self.weight, self.queue_timeout)
            .await?;
        next(context).await
    }
}

/// Adaptive additive increase and multiplicative decrease configuration.
#[derive(Clone, Copy, Debug)]
pub struct AdaptiveConfig {
    pub minimum: u32,
    pub initial: u32,
    pub maximum: u32,
    pub samples: u32,
    pub cooldown: Duration,
    pub target_latency: Duration,
    pub queue_capacity: usize,
}

struct Feedback {
    window: u32,
    samples: u32,
    unhealthy: u32,
    last: Duration,
}

/// Concurrency controller that adjusts a bulkhead after bounded feedback windows.
pub struct AdaptiveLimiter {
    bulkhead: Bulkhead,
    config: AdaptiveConfig,
    feedback: std::sync::Mutex<Feedback>,
}

impl AdaptiveLimiter {
    pub fn new(config: AdaptiveConfig) -> Result<Self, ConfigError> {
        if config.minimum == 0
            || config.minimum > config.initial
            || config.initial > config.maximum
            || config.samples == 0
            || config.cooldown.is_zero()
            || config.target_latency.is_zero()
        {
            return Err(ConfigError("invalid adaptive concurrency bounds"));
        }
        Ok(Self {
            bulkhead: Bulkhead::new(config.initial, config.queue_capacity, true)?,
            config,
            feedback: std::sync::Mutex::new(Feedback {
                window: config.initial,
                samples: 0,
                unhealthy: 0,
                last: Duration::ZERO,
            }),
        })
    }

    pub fn capacity(&self) -> Result<u32, Stop> {
        self.bulkhead.capacity()
    }

    pub fn layer(&self, weight: u32, queue_timeout: Duration) -> AdaptiveLayer<'_> {
        AdaptiveLayer {
            limiter: self,
            weight,
            queue_timeout,
        }
    }

    /// Report a sample. Fast successful samples increase capacity only under demand.
    pub fn observe(
        &self,
        now: Duration,
        elapsed: Duration,
        overloaded: bool,
        saturated: bool,
    ) -> Result<(), Stop> {
        let mut feedback = self.feedback.lock().map_err(|_| Stop::StatePoisoned)?;
        feedback.samples = feedback.samples.saturating_add(1);
        if overloaded || elapsed > self.config.target_latency {
            feedback.unhealthy = feedback.unhealthy.saturating_add(1);
        }
        if feedback.samples < self.config.samples
            || now.saturating_sub(feedback.last) < self.config.cooldown
        {
            return Ok(());
        }
        let new = if feedback.unhealthy.saturating_mul(4) >= feedback.samples {
            (feedback.window - feedback.window.div_ceil(4)).max(self.config.minimum)
        } else if feedback.unhealthy == 0 && saturated {
            feedback.window.saturating_add(1).min(self.config.maximum)
        } else {
            feedback.window
        };
        if new != feedback.window {
            // Publish capacity under the controller lock but wake only after releasing it.
            let (_, notification) = self.bulkhead.gate.change(|state| state.capacity = new)?;
            feedback.window = new;
            feedback.last = now;
            feedback.samples = 0;
            feedback.unhealthy = 0;
            drop(feedback);
            notification.send();
        } else {
            feedback.last = now;
            feedback.samples = 0;
            feedback.unhealthy = 0;
        }
        Ok(())
    }
}

/// Adaptive admission and completion sampling.
pub struct AdaptiveLayer<'a> {
    limiter: &'a AdaptiveLimiter,
    weight: u32,
    queue_timeout: Duration,
}

impl AdaptiveLayer<'_> {
    fn sample<T, E>(
        &self,
        context: Context<'_>,
        started: Duration,
        saturated: bool,
        outcome: &Outcome<T, E>,
    ) -> Result<(), Stop> {
        let now = context.now();
        let overloaded = matches!(
            outcome,
            Err(crate::Error::Stopped(Stop::Timeout | Stop::RateLimited))
        );
        if !matches!(outcome, Err(crate::Error::Stopped(Stop::Cancelled))) {
            self.limiter
                .observe(now, now.saturating_sub(started), overloaded, saturated)?;
        }
        Ok(())
    }

    fn saturated(&self) -> Result<bool, Stop> {
        self.limiter
            .bulkhead
            .gate
            .read(|state| state.used >= state.capacity)
    }
}

impl<T, E> Strategy<T, E> for AdaptiveLayer<'_> {
    fn run<'a>(
        &self,
        context: Context<'a>,
        _: &impl Sleeper,
        next: impl Fn(Context<'a>) -> Outcome<T, E>,
    ) -> Outcome<T, E> {
        let _permit = self
            .limiter
            .bulkhead
            .acquire(context, self.weight, self.queue_timeout)?;
        let saturated = self.saturated()?;
        let started = context.now();
        let result = next(context);
        self.sample(context, started, saturated, &result)?;
        result
    }
}

impl<T, E> AsyncStrategy<T, E> for AdaptiveLayer<'_> {
    async fn run_async<'a, F, Fut>(
        &self,
        context: Context<'a>,
        timer: &impl AsyncTimer,
        next: F,
    ) -> Outcome<T, E>
    where
        F: Fn(Context<'a>) -> Fut,
        Fut: Future<Output = Outcome<T, E>>,
    {
        let _permit = self
            .limiter
            .bulkhead
            .acquire_async(context, timer, self.weight, self.queue_timeout)
            .await?;
        let saturated = self.saturated()?;
        let started = context.now();
        let result = next(context).await;
        self.sample(context, started, saturated, &result)?;
        result
    }
}
