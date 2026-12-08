use crate::{Clock, ConfigError, Stop};
use core::{
    task::{Context as TaskContext, Poll},
    time::Duration,
};

/// Cooperative cancellation with optional asynchronous wake registration.
pub trait Cancellation: Sync {
    fn is_cancelled(&self) -> bool;

    /// A wakeable implementation records a registration key on first poll.
    fn poll_cancelled(
        &self,
        _: &mut TaskContext<'_>,
        _: &mut Option<usize>,
    ) -> Poll<Result<(), Stop>> {
        if self.is_cancelled() {
            Poll::Ready(Ok(()))
        } else {
            Poll::Pending
        }
    }

    /// Remove a registration created by poll_cancelled.
    fn unregister(&self, _: usize) {}
}

struct CancelWait<'a> {
    signal: &'a dyn Cancellation,
    slot: Option<usize>,
}

impl Drop for CancelWait<'_> {
    fn drop(&mut self) {
        if let Some(slot) = self.slot {
            self.signal.unregister(slot);
        }
    }
}
/// A cancellable execution budget. Each successful reservation spends one unit.
pub trait Budget: Sync {
    fn try_take(&self) -> bool;
}

/// Finite shared budget on targets with pointer-width atomics.
#[cfg(target_has_atomic = "ptr")]
#[derive(Debug)]
pub struct CounterBudget(core::sync::atomic::AtomicUsize);

#[cfg(target_has_atomic = "ptr")]
impl CounterBudget {
    pub const fn new(units: usize) -> Self {
        Self(core::sync::atomic::AtomicUsize::new(units))
    }

    pub fn remaining(&self) -> usize {
        self.0.load(core::sync::atomic::Ordering::Relaxed)
    }
}

#[cfg(target_has_atomic = "ptr")]
impl Budget for CounterBudget {
    fn try_take(&self) -> bool {
        use core::sync::atomic::Ordering::Relaxed;
        // This counter conveys no memory outside the atomic itself.
        let mut current = self.0.load(Relaxed);
        while let Some(next) = current.checked_sub(1) {
            match self
                .0
                .compare_exchange_weak(current, next, Relaxed, Relaxed)
            {
                Ok(_) => return true,
                Err(actual) => current = actual,
            }
        }
        false
    }
}

/// Structured notifications from an execution.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum Event {
    Completed {
        elapsed: Duration,
        result: Completion,
    },
    Retry {
        attempt: u32,
        delay: Duration,
    },
    Hedge {
        attempt: u32,
    },
    Circuit {
        from: CircuitState,
        to: CircuitState,
    },
    CacheHit,
    CacheMiss,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Completion {
    Success,
    Failure,
    Timeout,
    Cancelled,
    Rejected,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CircuitState {
    Closed,
    Open,
    HalfOpen,
    Isolated,
}

/// Event listeners can be called concurrently. Panics propagate to the caller.
pub trait EventSink: Sync {
    fn on_event(&self, name: Option<&str>, event: Event);
}

impl<F: Fn(Option<&str>, Event) + Sync> EventSink for F {
    fn on_event(&self, name: Option<&str>, event: Event) {
        self(name, event);
    }
}

/// Metadata and resources inherited by nested policies and attempts.
#[derive(Clone, Copy)]
pub struct Context<'a> {
    clock: &'a dyn Clock,
    pub(crate) deadline: Option<Duration>,
    cancel: Option<&'a dyn Cancellation>,
    #[cfg(feature = "std")]
    token: Option<&'a CancellationToken>,
    pub(crate) budget: Option<&'a dyn Budget>,
    pub(crate) retry_budget: Option<&'a dyn Budget>,
    sink: Option<&'a dyn EventSink>,
    pub(crate) name: Option<&'a str>,
    pub(crate) attempt: u32,
    pub(crate) hedge: u32,
}

impl<'a> Context<'a> {
    /// Start an execution in the supplied clock domain.
    pub fn new(clock: &'a dyn Clock) -> Self {
        Self {
            clock,
            deadline: None,
            cancel: None,
            #[cfg(feature = "std")]
            token: None,
            budget: None,
            retry_budget: None,
            sink: None,
            name: None,
            attempt: 1,
            hedge: 1,
        }
    }

    pub fn now(self) -> Duration {
        self.clock.now()
    }
    pub const fn deadline(self) -> Option<Duration> {
        self.deadline
    }
    pub const fn name(self) -> Option<&'a str> {
        self.name
    }
    pub const fn attempt(self) -> u32 {
        self.attempt
    }
    pub const fn hedge_attempt(self) -> u32 {
        self.hedge
    }

    /// Clip to an absolute deadline in this context's clock domain.
    pub fn with_deadline(mut self, deadline: Duration) -> Self {
        self.deadline = Some(
            self.deadline
                .map_or(deadline, |parent| parent.min(deadline)),
        );
        self
    }

    pub fn with_timeout(self, timeout: Duration) -> Result<Self, ConfigError> {
        self.now()
            .checked_add(timeout)
            .map(|d| self.with_deadline(d))
            .ok_or(ConfigError("deadline exceeds the timestamp range"))
    }

    /// Supply a polled signal. Use a wakeable token or timer to wake pending framework work.
    pub fn with_signal(mut self, signal: &'a impl Cancellation) -> Self {
        self.cancel = Some(signal);
        #[cfg(feature = "std")]
        {
            self.token = None;
        }
        self
    }

    #[cfg(feature = "std")]
    pub fn with_cancellation(mut self, token: &'a CancellationToken) -> Self {
        self.cancel = Some(token);
        self.token = Some(token);
        self
    }

    /// Charge the budget on each dispatched leaf operation or fallback.
    pub fn with_budget(mut self, budget: &'a impl Budget) -> Self {
        self.budget = Some(budget);
        self
    }

    /// Charge the budget for additional attempts admitted by the retry layer.
    pub fn with_retry_budget(mut self, budget: &'a impl Budget) -> Self {
        self.retry_budget = Some(budget);
        self
    }

    pub fn with_events(mut self, sink: &'a impl EventSink) -> Self {
        self.sink = Some(sink);
        self
    }

    pub(crate) fn event_start(self) -> Option<Duration> {
        self.sink.map(|_| self.now())
    }

    pub fn emit(self, event: Event) {
        if let Some(sink) = self.sink {
            sink.on_event(self.name, event);
        }
    }

    pub fn is_cancelled(self) -> bool {
        self.cancel.is_some_and(Cancellation::is_cancelled)
    }

    /// Check cancellation first, then expiry of the effective deadline.
    pub fn check(self) -> Result<(), Stop> {
        if self.is_cancelled() {
            return Err(Stop::Cancelled);
        }
        if self.deadline.is_some_and(|deadline| self.now() >= deadline) {
            return Err(Stop::Timeout);
        }
        Ok(())
    }

    pub(crate) fn reserve(self) -> Result<(), Stop> {
        self.check()?;
        if self.budget.is_some_and(|budget| !budget.try_take()) {
            return Err(Stop::BudgetExhausted);
        }
        Ok(())
    }

    pub(crate) async fn cancelled(self) -> Result<(), Stop> {
        let Some(signal) = self.cancel else {
            return core::future::pending().await;
        };
        let mut wait = CancelWait { signal, slot: None };
        core::future::poll_fn(|cx| signal.poll_cancelled(cx, &mut wait.slot)).await
    }
    #[cfg(feature = "std")]
    pub(crate) const fn has_signal(self) -> bool {
        self.cancel.is_some()
    }

    #[cfg(feature = "std")]
    pub(crate) const fn token(self) -> Option<&'a CancellationToken> {
        self.token
    }
}

#[cfg(feature = "std")]
mod shared {
    use super::*;
    use std::{
        collections::HashMap,
        sync::{
            Condvar, Mutex,
            atomic::{AtomicBool, Ordering},
        },
        task::Waker,
    };

    /// One-shot thread-safe cancellation with a bounded waiter registry.
    pub struct CancellationToken {
        cancelled: AtomicBool,
        waiters: Mutex<HashMap<usize, Waker>>,
        signal: Condvar,
        capacity: usize,
    }

    impl Default for CancellationToken {
        fn default() -> Self {
            Self::new()
        }
    }

    impl CancellationToken {
        pub fn new() -> Self {
            Self::with_capacity(1024)
        }

        pub fn with_capacity(capacity: usize) -> Self {
            Self {
                cancelled: AtomicBool::new(false),
                waiters: Mutex::new(HashMap::new()),
                signal: Condvar::new(),
                capacity,
            }
        }

        pub fn cancel(&self) {
            let mut waiters = self
                .waiters
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if self.cancelled.swap(true, Ordering::AcqRel) {
                return;
            }
            let pending = core::mem::take(&mut *waiters);
            drop(waiters);
            self.signal.notify_all();
            for (_, waker) in pending {
                crate::admission::wake(waker);
            }
        }

        pub fn is_cancelled(&self) -> bool {
            self.cancelled.load(Ordering::Acquire)
        }

        /// Wait asynchronously. The registry reports capacity pressure to framework waits.
        pub async fn wait(&self) -> Result<(), Stop> {
            let mut registration = CancelWait {
                signal: self,
                slot: None,
            };
            core::future::poll_fn(|cx| self.poll_cancelled(cx, &mut registration.slot)).await
        }

        pub(crate) fn wait_for(&self, duration: Duration) {
            let guard = self
                .waiters
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            drop(
                self.signal
                    .wait_timeout_while(guard, duration, |_| !self.is_cancelled())
                    .unwrap_or_else(std::sync::PoisonError::into_inner),
            );
        }
    }

    impl Cancellation for CancellationToken {
        fn is_cancelled(&self) -> bool {
            self.is_cancelled()
        }

        fn poll_cancelled(
            &self,
            cx: &mut TaskContext<'_>,
            slot: &mut Option<usize>,
        ) -> Poll<Result<(), Stop>> {
            let waker = cx.waker().clone();
            let mut waiters = self
                .waiters
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if self.is_cancelled() {
                return Poll::Ready(Ok(()));
            }
            let key = if let Some(key) = *slot {
                key
            } else {
                if waiters.len() == self.capacity {
                    return Poll::Ready(Err(Stop::WaitQueueFull));
                }
                let candidate = waiters.len();
                let key = if waiters.contains_key(&candidate) {
                    (0..candidate)
                        .find(|key| !waiters.contains_key(key))
                        .expect("an unused slot exists")
                } else {
                    candidate
                };
                *slot = Some(key);
                key
            };
            let old = waiters.insert(key, waker);
            drop(waiters);
            drop(old);
            Poll::Pending
        }

        fn unregister(&self, slot: usize) {
            let old = self
                .waiters
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .remove(&slot);
            drop(old);
        }
    }
    /// Independent, saturating counters. Snapshots can span concurrent updates.
    #[derive(Default)]
    pub struct Metrics {
        counters: [core::sync::atomic::AtomicUsize; 10],
        latency_nanos: core::sync::atomic::AtomicUsize,
    }

    #[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
    pub struct MetricsSnapshot {
        pub successes: usize,
        pub failures: usize,
        pub timeouts: usize,
        pub cancellations: usize,
        pub rejections: usize,
        pub retries: usize,
        pub hedges: usize,
        pub cache_hits: usize,
        pub cache_misses: usize,
        pub latency_nanos: usize,
        pub circuit_transitions: usize,
    }

    impl Metrics {
        pub fn snapshot(&self) -> MetricsSnapshot {
            let [
                successes,
                failures,
                timeouts,
                cancellations,
                rejections,
                retries,
                hedges,
                cache_hits,
                cache_misses,
                circuit_transitions,
            ] = self
                .counters
                .each_ref()
                .map(|value| value.load(Ordering::Relaxed));
            MetricsSnapshot {
                successes,
                failures,
                timeouts,
                cancellations,
                rejections,
                retries,
                hedges,
                cache_hits,
                cache_misses,
                circuit_transitions,
                latency_nanos: self.latency_nanos.load(Ordering::Relaxed),
            }
        }
    }

    impl EventSink for Metrics {
        fn on_event(&self, _: Option<&str>, event: Event) {
            fn add(counter: &core::sync::atomic::AtomicUsize, value: usize) {
                let mut old = counter.load(Ordering::Relaxed);
                loop {
                    match counter.compare_exchange_weak(
                        old,
                        old.saturating_add(value),
                        Ordering::Relaxed,
                        Ordering::Relaxed,
                    ) {
                        Ok(_) => return,
                        Err(actual) => old = actual,
                    }
                }
            }
            let index = match event {
                Event::Completed { elapsed, result } => {
                    add(
                        &self.latency_nanos,
                        usize::try_from(elapsed.as_nanos()).unwrap_or(usize::MAX),
                    );
                    match result {
                        Completion::Success => 0,
                        Completion::Failure => 1,
                        Completion::Timeout => 2,
                        Completion::Cancelled => 3,
                        Completion::Rejected => 4,
                    }
                }
                Event::Retry { .. } => 5,
                Event::Hedge { .. } => 6,
                Event::CacheHit => 7,
                Event::CacheMiss => 8,
                Event::Circuit { .. } => 9,
            };
            add(&self.counters[index], 1);
        }
    }
}

#[cfg(feature = "std")]
pub use shared::{CancellationToken, Metrics, MetricsSnapshot};
