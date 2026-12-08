//! Weighted rate limiting with five bounded algorithms and optional FIFO waiting.

use crate::{
    AsyncStrategy, AsyncTimer, ConfigError, Context, Outcome, Sleeper, Stop, Strategy,
    admission::{Admission, Gate},
};
use core::{future::Future, time::Duration};
use std::collections::VecDeque;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Algorithm {
    TokenBucket,
    LeakyBucket,
    FixedWindow,
    SlidingCounter,
    SlidingLog { max_entries: usize },
}

#[derive(Clone, Copy, Debug)]
pub struct RateConfig {
    pub algorithm: Algorithm,
    /// Refill or admission quota per period.
    pub limit: u32,
    pub period: Duration,
    /// Maximum bucket depth. Window algorithms use the lower of limit and burst.
    pub burst: u32,
    pub queue_capacity: usize,
    pub fifo: bool,
}

enum History {
    Token {
        credit: u128,
    },
    Leaky {
        debt: u128,
    },
    Window {
        index: u128,
        current: u32,
        previous: u32,
        sliding: bool,
    },
    Log {
        entries: VecDeque<(Duration, u32)>,
        total: u32,
        capacity: usize,
    },
}

struct State {
    limit: u32,
    burst: u32,
    period: Duration,
    last: Duration,
    history: History,
}

fn from_nanos(nanos: u128) -> Duration {
    Duration::new(
        (nanos / 1_000_000_000) as u64,
        (nanos % 1_000_000_000) as u32,
    )
}

fn delay(now: Duration, nanos: u128) -> Admission {
    if nanos > Duration::MAX.as_nanos() {
        Admission::Wait(None)
    } else {
        Admission::Wait(now.checked_add(from_nanos(nanos)))
    }
}

fn possible(state: &State, weight: u32) -> bool {
    match state.history {
        History::Token { .. } | History::Leaky { .. } => weight <= state.burst,
        _ => weight <= state.limit.min(state.burst),
    }
}

impl State {
    fn advance(&mut self, time: Duration) {
        let now = time.max(self.last);
        let elapsed = now.saturating_sub(self.last).as_nanos();
        let period = self.period.as_nanos();
        match &mut self.history {
            History::Token { credit } => {
                *credit = credit
                    .saturating_add(elapsed * u128::from(self.limit))
                    .min(period * u128::from(self.burst));
            }
            History::Leaky { debt } => {
                *debt = debt.saturating_sub(elapsed * u128::from(self.limit))
            }
            History::Window {
                index,
                current,
                previous,
                ..
            } => {
                let next_index = now.as_nanos() / period;
                if next_index > *index {
                    *previous = if next_index - *index == 1 {
                        *current
                    } else {
                        0
                    };
                    *current = 0;
                    *index = next_index;
                }
            }
            History::Log { entries, total, .. } => {
                while entries
                    .front()
                    .is_some_and(|(start, _)| now.saturating_sub(*start) >= self.period)
                {
                    if let Some((_, weight)) = entries.pop_front() {
                        *total -= weight;
                    }
                }
            }
        }
        self.last = now;
    }
}

fn admit(state: &mut State, now: Duration, weight: u32) -> Result<Admission, Stop> {
    if !possible(state, weight) {
        return Err(Stop::RateLimited);
    }
    state.advance(now);
    let now = state.last;
    let period = state.period.as_nanos();
    let units = u128::from(weight) * period;
    let burst = u128::from(state.burst) * period;
    let quota = state.limit.min(state.burst);
    let rate = u128::from(state.limit);
    match &mut state.history {
        History::Token { credit } => {
            if *credit < units {
                return Ok(delay(now, (units - *credit).div_ceil(rate)));
            }
            *credit -= units;
        }
        History::Leaky { debt } => {
            let needed = debt.saturating_add(units);
            if needed > burst {
                return Ok(delay(now, (needed - burst).div_ceil(rate)));
            }
            *debt = needed;
        }
        History::Window {
            current,
            previous,
            sliding,
            ..
        } => {
            let remaining = period - now.as_nanos() % period;
            let prior = if *sliding { u128::from(*previous) } else { 0 };
            let current_with_request = u128::from(*current) + u128::from(weight);
            if current_with_request > u128::from(quota) {
                return Ok(delay(now, remaining));
            }
            let room = (u128::from(quota) - current_with_request) * period;
            let previous_load = prior * remaining;
            if previous_load > room {
                return Ok(delay(
                    now,
                    (previous_load - room).div_ceil(prior).min(remaining),
                ));
            }
            *current += weight;
        }
        History::Log {
            entries,
            total,
            capacity,
        } => {
            if *total > quota - weight || entries.len() == *capacity {
                return Ok(Admission::Wait(
                    entries
                        .front()
                        .and_then(|(start, _)| start.checked_add(state.period)),
                ));
            }
            entries.push_back((now, weight));
            *total += weight;
        }
    }
    Ok(Admission::Granted)
}

/// A shareable limiter. Create it with a timestamp from the clock used by its callers.
pub struct RateLimiter {
    gate: Gate<State>,
}

impl RateLimiter {
    pub fn new(config: RateConfig, now: Duration) -> Result<Self, ConfigError> {
        if config.limit == 0 || config.burst == 0 || config.period.is_zero() {
            return Err(ConfigError("rate, burst, and period must be positive"));
        }
        let history = match config.algorithm {
            Algorithm::TokenBucket => History::Token {
                credit: config.period.as_nanos() * u128::from(config.burst),
            },
            Algorithm::LeakyBucket => History::Leaky { debt: 0 },
            Algorithm::FixedWindow | Algorithm::SlidingCounter => History::Window {
                index: now.as_nanos() / config.period.as_nanos(),
                current: 0,
                previous: 0,
                sliding: config.algorithm == Algorithm::SlidingCounter,
            },
            Algorithm::SlidingLog { max_entries } => {
                if max_entries == 0 {
                    return Err(ConfigError("sliding log capacity must be positive"));
                }
                History::Log {
                    entries: VecDeque::new(),
                    total: 0,
                    capacity: max_entries,
                }
            }
        };
        Ok(Self {
            gate: Gate::new(
                State {
                    limit: config.limit,
                    burst: config.burst,
                    period: config.period,
                    last: now,
                    history,
                },
                config.queue_capacity,
                config.fifo,
                Stop::RateLimited,
            ),
        })
    }

    /// Apply new rates and burst ceilings without clearing prior consumption.
    pub fn set_limits(&self, now: Duration, limit: u32, burst: u32) -> Result<(), Stop> {
        if limit == 0 || burst == 0 {
            return Err(ConfigError("rate and burst must be positive").into());
        }
        self.gate.update(|state| {
            state.advance(now);
            state.limit = limit;
            state.burst = burst;
            if let History::Token { credit } = &mut state.history {
                *credit = (*credit).min(state.period.as_nanos() * u128::from(burst));
            }
        })
    }

    /// Consume weighted rate capacity immediately when available.
    pub fn try_acquire(&self, context: Context<'_>, weight: u32) -> Result<(), Stop> {
        self.gate.try_take(context, weight, &admit)
    }

    /// Wait for rate capacity on the current thread until admission or expiry.
    pub fn acquire(
        &self,
        context: Context<'_>,
        weight: u32,
        queue_timeout: Duration,
    ) -> Result<(), Stop> {
        self.gate
            .take_blocking(context, weight, queue_timeout, &admit, &possible)
    }

    /// Wait for weighted rate capacity without blocking the executor thread.
    pub async fn acquire_async(
        &self,
        context: Context<'_>,
        timer: &impl AsyncTimer,
        weight: u32,
        queue_timeout: Duration,
    ) -> Result<(), Stop> {
        self.gate
            .take_async(context, timer, weight, queue_timeout, &admit, &possible)
            .await
    }

    pub fn layer(&self, weight: u32, queue_timeout: Duration) -> RateLimit<'_> {
        RateLimit {
            limiter: self,
            weight,
            queue_timeout,
        }
    }
}

/// Weighted rate-limiter middleware.
pub struct RateLimit<'a> {
    limiter: &'a RateLimiter,
    weight: u32,
    queue_timeout: Duration,
}

impl<T, E> Strategy<T, E> for RateLimit<'_> {
    fn run<'a>(
        &self,
        context: Context<'a>,
        _: &impl Sleeper,
        next: impl Fn(Context<'a>) -> Outcome<T, E>,
    ) -> Outcome<T, E> {
        self.limiter
            .acquire(context, self.weight, self.queue_timeout)?;
        next(context)
    }
}

impl<T, E> AsyncStrategy<T, E> for RateLimit<'_> {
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
        self.limiter
            .acquire_async(context, timer, self.weight, self.queue_timeout)
            .await?;
        next(context).await
    }
}
