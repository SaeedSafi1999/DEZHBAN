//! Finite retries, backoff, result classification, and non-cryptographic jitter.

use crate::{
    AsyncStrategy, AsyncTimer, Cause, ConfigError, Context, Error, Event, Outcome, Sleeper, Stop,
    Strategy,
};
use core::{future::Future, time::Duration};

/// Backoff before successive retries. The first retry uses index one.
#[derive(Clone, Copy, Debug)]
pub enum Backoff {
    Fixed(Duration),
    Linear(Duration),
    Exponential(Duration),
    Custom(fn(u32) -> Duration),
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Jitter {
    #[default]
    None,
    Full,
    Equal,
    Decorrelated,
}

/// Non-cryptographic randomness used only for retry jitter.
pub trait RandomSource {
    fn next_u64(&mut self) -> u64;
}

/// Small deterministic SplitMix64 generator.
pub struct SeededRandom(u64);

impl SeededRandom {
    pub const fn new(seed: u64) -> Self {
        Self(seed)
    }
}

impl RandomSource for SeededRandom {
    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e3779b97f4a7c15);
        let mut value = self.0;
        value = (value ^ (value >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
        value = (value ^ (value >> 27)).wrapping_mul(0x94d049bb133111eb);
        value ^ (value >> 31)
    }
}

#[derive(Clone, Copy, Debug)]
pub struct RetryConfig {
    pub max_attempts: u32,
    pub max_elapsed: Option<Duration>,
    pub max_delay: Duration,
    pub backoff: Backoff,
    pub jitter: Jitter,
    /// Mixes into the per-execution seed. Use different seeds across independent services.
    pub seed: u64,
}

impl Default for RetryConfig {
    fn default() -> Self {
        Self {
            max_attempts: 3,
            max_elapsed: None,
            max_delay: Duration::from_secs(5),
            backoff: Backoff::Exponential(Duration::from_millis(100)),
            jitter: Jitter::Full,
            seed: 0,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Decision {
    Return,
    Retry,
    RetryAfter(Duration),
}

/// Default policy retries user operation errors.
pub fn operation_errors<T, E>(outcome: &Outcome<T, E>, _: Context<'_>) -> Decision {
    if matches!(outcome, Err(Error::Operation(_))) {
        Decision::Retry
    } else {
        Decision::Return
    }
}

#[doc(hidden)]
pub struct DefaultClassifier;

#[doc(hidden)]
pub struct Classifier<P>(P);

/// Configured retry layer. Use an event listener for attempt callbacks.
pub struct Retry<P = DefaultClassifier, R = fn(u64) -> SeededRandom> {
    config: RetryConfig,
    predicate: P,
    random: R,
}

impl Retry {
    pub fn new(config: RetryConfig) -> Result<Self, ConfigError> {
        if config.max_attempts == 0 {
            return Err(ConfigError("retry needs at least one attempt"));
        }
        Ok(Self {
            config,
            predicate: DefaultClassifier,
            random: SeededRandom::new,
        })
    }
}

impl<P, R> Retry<P, R> {
    /// Replace the operation-error policy with a typed result or error classifier.
    pub fn when<F>(self, predicate: F) -> Retry<Classifier<F>, R> {
        Retry {
            config: self.config,
            predicate: Classifier(predicate),
            random: self.random,
        }
    }

    /// Provide a per-execution RNG factory. Ignore the seed argument for deterministic test streams.
    pub fn random_source<F, G: RandomSource>(self, random: F) -> Retry<P, F>
    where
        F: Fn(u64) -> G,
    {
        Retry {
            config: self.config,
            predicate: self.predicate,
            random,
        }
    }
}

trait Classify<T, E> {
    fn decision(&self, outcome: &Outcome<T, E>, context: Context<'_>) -> Decision;
}

impl<T, E> Classify<T, E> for DefaultClassifier {
    fn decision(&self, outcome: &Outcome<T, E>, context: Context<'_>) -> Decision {
        operation_errors(outcome, context)
    }
}

impl<T, E, P: for<'a> Fn(&Outcome<T, E>, Context<'a>) -> Decision> Classify<T, E>
    for Classifier<P>
{
    fn decision(&self, outcome: &Outcome<T, E>, context: Context<'_>) -> Decision {
        (self.0)(outcome, context)
    }
}

fn delay_from_nanos(nanos: u128) -> Duration {
    Duration::new(
        (nanos / 1_000_000_000) as u64,
        (nanos % 1_000_000_000) as u32,
    )
}

fn random_delay(random: &mut impl RandomSource, low: Duration, high: Duration) -> Duration {
    let width = high.saturating_sub(low).as_nanos();
    // Two 48-bit chunks cover the entire Duration domain (less than 2^95 ns).
    let value = (u128::from(random.next_u64() >> 16) << 48) | u128::from(random.next_u64() >> 16);
    low.saturating_add(delay_from_nanos(value % (width + 1)))
}

fn backoff(
    config: RetryConfig,
    attempt: u32,
    previous: Duration,
    random: &mut impl RandomSource,
) -> Duration {
    let raw = match config.backoff {
        Backoff::Fixed(delay) => delay,
        Backoff::Linear(step) => step.saturating_mul(attempt),
        Backoff::Exponential(base) => {
            let exponent = attempt - 1;
            let nanos = base
                .as_nanos()
                .checked_shl(exponent)
                .filter(|value| (*value >> exponent) == base.as_nanos())
                .unwrap_or(if base.is_zero() { 0 } else { u128::MAX });
            delay_from_nanos(nanos.min(config.max_delay.as_nanos()))
        }
        Backoff::Custom(calculate) => calculate(attempt),
    }
    .min(config.max_delay);
    match config.jitter {
        Jitter::None => raw,
        Jitter::Full => random_delay(random, Duration::ZERO, raw),
        Jitter::Equal => random_delay(random, raw / 2, raw),
        Jitter::Decorrelated => {
            let low = match config.backoff {
                Backoff::Fixed(base) | Backoff::Linear(base) | Backoff::Exponential(base) => {
                    base.min(config.max_delay)
                }
                Backoff::Custom(_) => raw,
            };
            let high = previous.saturating_mul(3).max(low).min(config.max_delay);
            random_delay(random, low, high)
        }
    }
}

fn exhausted<T, E>(attempts: u32, outcome: Outcome<T, E>) -> Outcome<T, E> {
    let last = match outcome {
        Ok(value) => Cause::Rejected(value),
        Err(Error::Operation(error)) => Cause::Operation(error),
        Err(Error::Stopped(stop)) => Cause::Stopped(stop),
        #[cfg(feature = "alloc")]
        Err(error) => {
            return Err(Error::RetryFailed {
                attempts,
                last: alloc::boxed::Box::new(error),
            });
        }
        #[cfg(not(feature = "alloc"))]
        other => Error::cause(other),
    };
    Err(Error::RetryExhausted { attempts, last })
}

struct Run<R> {
    config: RetryConfig,
    end: Option<Duration>,
    random: R,
    previous: Duration,
}

impl<R: RandomSource> Run<R> {
    fn new(
        config: RetryConfig,
        now: Duration,
        random: impl FnOnce(u64) -> R,
    ) -> Result<Self, Stop> {
        let end = config
            .max_elapsed
            .map(|duration| {
                now.checked_add(duration)
                    .ok_or(ConfigError("retry deadline exceeds timestamp range"))
            })
            .transpose()?;
        #[cfg(target_has_atomic = "ptr")]
        let sequence = {
            static SEQUENCE: core::sync::atomic::AtomicUsize =
                core::sync::atomic::AtomicUsize::new(0);
            SEQUENCE.fetch_add(1, core::sync::atomic::Ordering::Relaxed) as u64
        };
        #[cfg(not(target_has_atomic = "ptr"))]
        let sequence = 0_u64;
        Ok(Self {
            config,
            end,
            random: random(config.seed ^ (now.as_nanos() as u64) ^ sequence.rotate_left(31)),
            previous: Duration::ZERO,
        })
    }

    fn next_time(
        &mut self,
        context: Context<'_>,
        decision: Decision,
    ) -> Result<Option<Duration>, Stop> {
        context.check()?;
        if context.attempt >= self.config.max_attempts {
            return Ok(None);
        }
        let mut delay = backoff(
            self.config,
            context.attempt,
            self.previous,
            &mut self.random,
        );
        self.previous = delay;
        if let Decision::RetryAfter(hint) = decision {
            delay = delay.max(hint);
        }
        let Some(until) = context.now().checked_add(delay) else {
            return Ok(None);
        };
        if self.end.is_some_and(|end| until >= end)
            || context.deadline().is_some_and(|end| until >= end)
        {
            return Ok(None);
        }
        context.emit(Event::Retry {
            attempt: context.attempt + 1,
            delay,
        });
        Ok(Some(until))
    }

    fn dispatch(&self, context: Context<'_>) -> Result<bool, Stop> {
        context.check()?;
        if self.end.is_some_and(|end| context.now() >= end) {
            return Ok(false);
        }
        if context
            .retry_budget
            .is_some_and(|budget| !budget.try_take())
        {
            return Err(Stop::RetryBudgetExhausted);
        }
        Ok(true)
    }
}

impl<T, E, P: Classify<T, E>, R: Fn(u64) -> G, G: RandomSource> Strategy<T, E> for Retry<P, R> {
    fn run<'a>(
        &self,
        mut context: Context<'a>,
        sleeper: &impl Sleeper,
        next: impl Fn(Context<'a>) -> Outcome<T, E>,
    ) -> Outcome<T, E> {
        let mut run = Run::new(self.config, context.now(), &self.random)?;
        context.attempt = 1;
        loop {
            context.check()?;
            let outcome = next(context);
            let decision = self.predicate.decision(&outcome, context);
            if decision == Decision::Return {
                return outcome;
            }
            let Some(until) = run.next_time(context, decision)? else {
                return exhausted(context.attempt, outcome);
            };
            crate::runtime::sleep_blocking(context, sleeper, until)?;
            if !run.dispatch(context)? {
                return exhausted(context.attempt, outcome);
            }
            context.attempt += 1;
        }
    }
}

impl<T, E, P: Classify<T, E>, R: Fn(u64) -> G, G: RandomSource> AsyncStrategy<T, E>
    for Retry<P, R>
{
    async fn run_async<'a, F, Fut>(
        &self,
        mut context: Context<'a>,
        timer: &impl AsyncTimer,
        next: F,
    ) -> Outcome<T, E>
    where
        F: Fn(Context<'a>) -> Fut,
        Fut: Future<Output = Outcome<T, E>>,
    {
        let mut run = Run::new(self.config, context.now(), &self.random)?;
        context.attempt = 1;
        loop {
            context.check()?;
            let outcome = next(context).await;
            let decision = self.predicate.decision(&outcome, context);
            if decision == Decision::Return {
                return outcome;
            }
            let Some(until) = run.next_time(context, decision)? else {
                return exhausted(context.attempt, outcome);
            };
            crate::runtime::sleep_async(context, timer, until).await?;
            if !run.dispatch(context)? {
                return exhausted(context.attempt, outcome);
            }
            context.attempt += 1;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exponential_saturates_for_extreme_attempts() {
        let config = RetryConfig {
            backoff: Backoff::Exponential(Duration::MAX),
            max_delay: Duration::MAX,
            jitter: Jitter::None,
            ..RetryConfig::default()
        };
        let mut random = SeededRandom::new(1);
        assert_eq!(
            backoff(config, u32::MAX, Duration::ZERO, &mut random),
            Duration::MAX
        );
        let zero = RetryConfig {
            backoff: Backoff::Exponential(Duration::ZERO),
            ..config
        };
        assert_eq!(
            backoff(zero, u32::MAX, Duration::ZERO, &mut random),
            Duration::ZERO
        );
    }

    #[test]
    fn seeded_jitter_is_reproducible_within_its_bounds() {
        let maximum = Duration::from_secs(10);
        let config = RetryConfig {
            max_delay: maximum,
            backoff: Backoff::Fixed(maximum),
            jitter: Jitter::Equal,
            ..RetryConfig::default()
        };
        let mut first = SeededRandom::new(123);
        let mut second = SeededRandom::new(123);
        for _ in 0..500 {
            let a = backoff(config, 1, Duration::ZERO, &mut first);
            let b = backoff(config, 1, Duration::ZERO, &mut second);
            assert_eq!(a, b);
            assert!((maximum / 2..=maximum).contains(&a));
        }
    }
}
