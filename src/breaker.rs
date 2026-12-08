//! Concurrent circuit breaker with bounded count and time windows.

use crate::{
    AsyncStrategy, AsyncTimer, CircuitState, ConfigError, Context, Event, Outcome, Sleeper, Stop,
    Strategy,
};
use core::{future::Future, time::Duration};
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
};

#[derive(Clone, Copy, Debug)]
pub enum Window {
    Count(usize),
    /// Fixed buckets retaining the current and preceding buckets.
    Time {
        buckets: usize,
        resolution: Duration,
    },
}

#[derive(Clone, Copy, Debug)]
pub struct BreakerConfig {
    pub window: Window,
    pub minimum_throughput: usize,
    pub failure_count: Option<usize>,
    /// Trip threshold in basis points, within 1..=10_000.
    pub failure_ratio: Option<u16>,
    pub slow_call: Option<Duration>,
    pub slow_ratio: Option<u16>,
    pub break_duration: Duration,
    pub half_open_probes: u32,
}

impl Default for BreakerConfig {
    fn default() -> Self {
        Self {
            window: Window::Count(100),
            minimum_throughput: 10,
            failure_count: None,
            failure_ratio: Some(5_000),
            slow_call: None,
            slow_ratio: None,
            break_duration: Duration::from_secs(30),
            half_open_probes: 2,
        }
    }
}

#[derive(Clone, Copy, Default)]
struct Counts {
    total: usize,
    failures: usize,
    slow: usize,
}

impl Counts {
    fn add(&mut self, sample: Self) {
        self.total += sample.total;
        self.failures += sample.failures;
        self.slow += sample.slow;
    }

    fn remove(&mut self, sample: Self) {
        self.total -= sample.total;
        self.failures -= sample.failures;
        self.slow -= sample.slow;
    }
}

enum Samples {
    Count {
        ring: VecDeque<Counts>,
        capacity: usize,
    },
    Time {
        ring: VecDeque<(u128, Counts)>,
        capacity: usize,
        resolution: Duration,
    },
}

impl Samples {
    fn clear(&mut self) {
        match self {
            Self::Count { ring, .. } => ring.clear(),
            Self::Time { ring, .. } => ring.clear(),
        }
    }

    fn add(&mut self, totals: &mut Counts, time: Duration, sample: Counts) {
        match self {
            Self::Count { ring, capacity } => {
                if ring.len() == *capacity {
                    if let Some(expired) = ring.pop_front() {
                        totals.remove(expired);
                    }
                }
                ring.push_back(sample);
            }
            Self::Time {
                ring,
                capacity,
                resolution,
            } => {
                let index = time.as_nanos() / resolution.as_nanos();
                while ring
                    .front()
                    .is_some_and(|(bucket, _)| index.saturating_sub(*bucket) >= *capacity as u128)
                {
                    if let Some((_, expired)) = ring.pop_front() {
                        totals.remove(expired);
                    }
                }
                if let Some((_, bucket)) = ring.back_mut().filter(|(bucket, _)| *bucket == index) {
                    bucket.add(sample);
                } else {
                    ring.push_back((index, sample));
                }
            }
        }
        totals.add(sample);
    }
}

enum Mode {
    Closed,
    Open { since: Duration },
    HalfOpen { running: u32, passed: u32 },
    Isolated,
}

impl Mode {
    fn state(&self) -> CircuitState {
        match self {
            Self::Closed => CircuitState::Closed,
            Self::Open { .. } => CircuitState::Open,
            Self::HalfOpen { .. } => CircuitState::HalfOpen,
            Self::Isolated => CircuitState::Isolated,
        }
    }
}

struct State {
    generation: Arc<()>,
    mode: Mode,
    samples: Samples,
    totals: Counts,
    last: Duration,
}

impl State {
    fn change(&mut self, mode: Mode) -> Event {
        let from = self.mode.state();
        let to = mode.state();
        self.mode = mode;
        self.generation = Arc::new(());
        self.samples.clear();
        self.totals = Counts::default();
        Event::Circuit { from, to }
    }
}

/// Shareable circuit breaker. State advances on admission and completion.
pub struct CircuitBreaker {
    config: BreakerConfig,
    state: Mutex<State>,
}

impl CircuitBreaker {
    pub fn new(config: BreakerConfig) -> Result<Self, ConfigError> {
        let ratio_valid = |ratio: u16| (1..=10_000).contains(&ratio);
        if config.minimum_throughput == 0
            || config.half_open_probes == 0
            || config.break_duration.is_zero()
            || config.failure_count == Some(0)
            || config.failure_ratio.is_some_and(|r| !ratio_valid(r))
            || config.slow_ratio.is_some_and(|r| !ratio_valid(r))
            || config.slow_call.is_some_and(|d| d.is_zero())
            || config.slow_ratio.is_some() != config.slow_call.is_some()
            || (config.failure_count.is_none()
                && config.failure_ratio.is_none()
                && config.slow_ratio.is_none())
        {
            return Err(ConfigError("invalid circuit breaker thresholds"));
        }
        let samples = match config.window {
            Window::Count(capacity)
                if capacity >= config.minimum_throughput
                    && config.failure_count.is_none_or(|n| n <= capacity) =>
            {
                Samples::Count {
                    ring: VecDeque::new(),
                    capacity,
                }
            }
            Window::Time {
                buckets,
                resolution,
            } if buckets > 0 && !resolution.is_zero() => Samples::Time {
                ring: VecDeque::new(),
                capacity: buckets,
                resolution,
            },
            _ => return Err(ConfigError("invalid circuit breaker window")),
        };
        Ok(Self {
            config,
            state: Mutex::new(State {
                generation: Arc::new(()),
                mode: Mode::Closed,
                samples,
                totals: Counts::default(),
                last: Duration::ZERO,
            }),
        })
    }

    pub fn state(&self) -> Result<CircuitState, Stop> {
        self.state
            .lock()
            .map(|state| state.mode.state())
            .map_err(|_| Stop::StatePoisoned)
    }

    /// Reject new admissions until a manual reset.
    pub fn isolate(&self, context: Context<'_>) -> Result<(), Stop> {
        self.manual(context, Mode::Isolated)
    }
    /// Close the circuit and discard samples from the previous generation.
    pub fn reset(&self, context: Context<'_>) -> Result<(), Stop> {
        self.manual(context, Mode::Closed)
    }

    fn manual(&self, context: Context<'_>, mode: Mode) -> Result<(), Stop> {
        let event = self
            .state
            .lock()
            .map_err(|_| Stop::StatePoisoned)?
            .change(mode);
        context.emit(event);
        Ok(())
    }

    /// Wrap operations with the default classifier for operation and timeout failures.
    pub fn layer(&self) -> Breaker<'_, DefaultClassifier> {
        Breaker {
            breaker: self,
            classify: DefaultClassifier,
        }
    }

    /// Wrap operations with a classifier that receives the typed outcome and elapsed time.
    pub fn classified<P>(&self, classify: P) -> Breaker<'_, Classifier<P>> {
        Breaker {
            breaker: self,
            classify: Classifier(classify),
        }
    }

    fn acquire(&self, context: Context<'_>) -> Result<Probe<'_>, Stop> {
        context.check()?;
        let now = context.now();
        let mut state = self.state.lock().map_err(|_| Stop::StatePoisoned)?;
        state.last = state.last.max(now);
        let event = if matches!(state.mode, Mode::Open { since } if state.last.saturating_sub(since) >= self.config.break_duration)
        {
            Some(state.change(Mode::HalfOpen {
                running: 0,
                passed: 0,
            }))
        } else {
            None
        };
        let half_open = match &mut state.mode {
            Mode::Closed => false,
            Mode::HalfOpen { running, passed }
                if running.saturating_add(*passed) < self.config.half_open_probes =>
            {
                *running += 1;
                true
            }
            _ => return Err(Stop::CircuitOpen),
        };
        let probe = Probe {
            breaker: self,
            generation: state.generation.clone(),
            half_open,
            active: true,
        };
        drop(state);
        if let Some(event) = event {
            context.emit(event);
        }
        Ok(probe)
    }

    fn trips(&self, counts: Counts) -> bool {
        let ratio = |value: usize, threshold: u16| {
            (value as u128) * 10_000 >= (counts.total as u128) * u128::from(threshold)
        };
        counts.total >= self.config.minimum_throughput
            && (self
                .config
                .failure_count
                .is_some_and(|count| counts.failures >= count)
                || self
                    .config
                    .failure_ratio
                    .is_some_and(|threshold| ratio(counts.failures, threshold))
                || self
                    .config
                    .slow_ratio
                    .is_some_and(|threshold| ratio(counts.slow, threshold)))
    }
}

struct Probe<'a> {
    breaker: &'a CircuitBreaker,
    generation: Arc<()>,
    half_open: bool,
    active: bool,
}

impl Probe<'_> {
    fn finish(
        mut self,
        context: Context<'_>,
        elapsed: Duration,
        failure: bool,
    ) -> Result<(), Stop> {
        let now = context.now();
        let mut state = self.breaker.state.lock().map_err(|_| Stop::StatePoisoned)?;
        if !Arc::ptr_eq(&state.generation, &self.generation) {
            return Ok(());
        }
        self.active = false;
        state.last = now.max(state.last);
        let now = state.last;
        let slow = self
            .breaker
            .config
            .slow_call
            .is_some_and(|threshold| elapsed >= threshold);
        let event = if let Mode::HalfOpen { running, passed } = &mut state.mode {
            *running -= 1;
            if failure || slow {
                Some(state.change(Mode::Open { since: now }))
            } else {
                *passed += 1;
                if *passed == self.breaker.config.half_open_probes {
                    Some(state.change(Mode::Closed))
                } else {
                    None
                }
            }
        } else {
            let State {
                samples, totals, ..
            } = &mut *state;
            if totals.total == usize::MAX {
                samples.clear();
                *totals = Counts::default();
            }
            samples.add(
                totals,
                now,
                Counts {
                    total: 1,
                    failures: usize::from(failure),
                    slow: usize::from(slow),
                },
            );
            if self.breaker.trips(*totals) {
                Some(state.change(Mode::Open { since: now }))
            } else {
                None
            }
        };
        drop(state);
        if let Some(event) = event {
            context.emit(event);
        }
        Ok(())
    }
}

impl Drop for Probe<'_> {
    fn drop(&mut self) {
        if !self.active || !self.half_open {
            return;
        }
        let mut state = self
            .breaker
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if Arc::ptr_eq(&state.generation, &self.generation) {
            if let Mode::HalfOpen { running, .. } = &mut state.mode {
                *running -= 1;
            }
        }
    }
}

/// Breaker middleware with a caller-provided outcome classifier.
pub struct Breaker<'a, P> {
    breaker: &'a CircuitBreaker,
    classify: P,
}

#[doc(hidden)]
pub struct DefaultClassifier;

#[doc(hidden)]
pub struct Classifier<P>(P);

trait Classify<T, E> {
    fn failed(&self, outcome: &Outcome<T, E>, elapsed: Duration) -> bool;
}

impl<T, E> Classify<T, E> for DefaultClassifier {
    fn failed(&self, outcome: &Outcome<T, E>, _: Duration) -> bool {
        matches!(
            outcome,
            Err(crate::Error::Operation(_)
                | crate::Error::Stopped(Stop::Timeout)
                | crate::Error::RetryExhausted { .. }
                | crate::Error::RetryFailed { .. }
                | crate::Error::HedgeExhausted { .. }
                | crate::Error::FallbackFailed { .. }
                | crate::Error::FallbackChainFailed { .. })
        )
    }
}

impl<T, E, P: Fn(&Outcome<T, E>, Duration) -> bool> Classify<T, E> for Classifier<P> {
    fn failed(&self, outcome: &Outcome<T, E>, elapsed: Duration) -> bool {
        (self.0)(outcome, elapsed)
    }
}

impl<T, E, P: Classify<T, E>> Strategy<T, E> for Breaker<'_, P> {
    fn run<'a>(
        &self,
        context: Context<'a>,
        _: &impl Sleeper,
        next: impl Fn(Context<'a>) -> Outcome<T, E>,
    ) -> Outcome<T, E> {
        let probe = self.breaker.acquire(context)?;
        let started = context.now();
        let outcome = next(context);
        if !matches!(outcome, Err(crate::Error::Stopped(Stop::Cancelled))) {
            let elapsed = context.now().saturating_sub(started);
            probe.finish(context, elapsed, self.classify.failed(&outcome, elapsed))?;
        }
        outcome
    }
}

impl<T, E, P: Classify<T, E>> AsyncStrategy<T, E> for Breaker<'_, P> {
    async fn run_async<'a, F, Fut>(
        &self,
        context: Context<'a>,
        _: &impl AsyncTimer,
        next: F,
    ) -> Outcome<T, E>
    where
        F: Fn(Context<'a>) -> Fut,
        Fut: Future<Output = Outcome<T, E>>,
    {
        let probe = self.breaker.acquire(context)?;
        let started = context.now();
        let outcome = next(context).await;
        if !matches!(outcome, Err(crate::Error::Stopped(Stop::Cancelled))) {
            let elapsed = context.now().saturating_sub(started);
            probe.finish(context, elapsed, self.classify.failed(&outcome, elapsed))?;
        }
        outcome
    }
}
