//! Explicitly opted-in duplicate attempts for idempotent operations.

use crate::{AsyncStrategy, AsyncTimer, ConfigError, Context, Event, Outcome};
use alloc::{boxed::Box, vec::Vec};
use core::{
    future::{Future, poll_fn},
    pin::{Pin, pin},
    task::Poll,
    time::Duration,
};

/// Confirms the caller has assessed duplicate execution and external side effects.
#[derive(Clone, Copy, Debug)]
pub enum DuplicateExecution {
    Allowed,
}

#[derive(Clone, Copy, Debug)]
pub struct HedgeConfig {
    pub max_attempts: u32,
    pub max_parallel: u32,
    pub delay: Duration,
    pub duplicate_execution: DuplicateExecution,
}

/// Bounded hedge layer. Completed but rejected outcomes are retained as a fallback.
pub struct Hedge<P = AcceptSuccess> {
    config: HedgeConfig,
    accept: P,
}

#[doc(hidden)]
pub struct AcceptSuccess;

#[doc(hidden)]
pub struct Predicate<P>(P);

/// Classifies hedge outcomes for acceptance.
pub trait Accept<T, E> {
    fn accepts(&self, outcome: &Outcome<T, E>) -> bool;
}

impl<T, E> Accept<T, E> for AcceptSuccess {
    fn accepts(&self, outcome: &Outcome<T, E>) -> bool {
        outcome.is_ok()
    }
}

impl<T, E, P: Fn(&Outcome<T, E>) -> bool> Accept<T, E> for Predicate<P> {
    fn accepts(&self, outcome: &Outcome<T, E>) -> bool {
        (self.0)(outcome)
    }
}

impl Hedge {
    pub fn new(config: HedgeConfig) -> Result<Self, ConfigError> {
        if config.max_attempts == 0
            || config.max_parallel == 0
            || config.max_parallel > config.max_attempts
        {
            return Err(ConfigError("invalid hedge attempt or concurrency bounds"));
        }
        Ok(Self {
            config,
            accept: AcceptSuccess,
        })
    }
}

impl<P> Hedge<P> {
    pub fn accept<Q>(self, predicate: Q) -> Hedge<Predicate<Q>> {
        Hedge {
            config: self.config,
            accept: Predicate(predicate),
        }
    }
}

type Attempt<F> = Pin<Box<F>>;

enum Step<T, E> {
    Complete(Outcome<T, E>),
    Launch,
}

fn exhausted<T, E>(attempts: u32, last: Option<Outcome<T, E>>) -> Outcome<T, E> {
    Err(crate::Error::HedgeExhausted {
        attempts,
        last: last.map(crate::Error::cause),
    })
}

impl<T, E, P: Accept<T, E>> AsyncStrategy<T, E> for Hedge<P> {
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
        let work = async {
            let mut active: Vec<Attempt<Fut>> = Vec::new();
            let mut last = None;
            let mut launched = 0;
            let mut due = Some(context.now());
            loop {
                context.check()?;
                if launched < self.config.max_attempts
                    && (active.len() as u32) < self.config.max_parallel
                    && due.is_some_and(|time| context.now() >= time)
                {
                    launched += 1;
                    let mut child = context;
                    child.hedge = launched;
                    if launched > 1 {
                        child.emit(Event::Hedge { attempt: launched });
                    }
                    active.push(Box::pin(next(child)));
                    due = context.now().checked_add(self.config.delay);
                }
                if active.is_empty() && (launched == self.config.max_attempts || due.is_none()) {
                    return exhausted(launched, last);
                }
                let can_launch = launched < self.config.max_attempts
                    && (active.len() as u32) < self.config.max_parallel;
                let mut delay = pin!(async {
                    if let Some(time) = due.filter(|_| can_launch) {
                        if context.now() < time {
                            timer.sleep_until(time).await;
                        }
                    } else {
                        core::future::pending::<()>().await;
                    }
                });
                let step = poll_fn(|cx| {
                    for index in 0..active.len() {
                        if let Poll::Ready(outcome) = active[index].as_mut().poll(cx) {
                            drop(active.remove(index));
                            return Poll::Ready(Step::Complete(outcome));
                        }
                    }
                    if delay.as_mut().poll(cx).is_ready() {
                        Poll::Ready(Step::Launch)
                    } else {
                        Poll::Pending
                    }
                })
                .await;
                if let Step::Complete(outcome) = step {
                    if self.accept.accepts(&outcome) {
                        return outcome;
                    }
                    last = Some(outcome);
                }
            }
        };
        crate::runtime::interruptible(context, timer, work).await?
    }
}

#[cfg(feature = "threaded")]
mod threaded {
    use super::*;
    use crate::{Cancellation, CancellationToken, Stop};
    use std::{sync::mpsc, thread};

    /// A blocking hedge adapter. A custom implementation must enforce the
    /// configured scheduling bounds and stop or join owned work before returning.
    pub trait ScopedExecutor {
        fn race<T: Send, E: Send>(
            &self,
            config: HedgeConfig,
            context: Context<'_>,
            operation: impl Fn(Context<'_>) -> Outcome<T, E> + Sync,
            accept: impl Fn(&Outcome<T, E>) -> bool,
        ) -> Outcome<T, E>;
    }

    /// Scoped thread adapter for synchronous operations that can cooperate with cancellation.
    #[derive(Clone, Copy, Debug, Default)]
    pub struct ThreadExecutor;

    struct StopWorkers<'a> {
        parent: Context<'a>,
        winner: CancellationToken,
    }
    impl Cancellation for StopWorkers<'_> {
        fn is_cancelled(&self) -> bool {
            self.winner.is_cancelled() || self.parent.is_cancelled()
        }
    }

    struct CancelOnDrop<'a>(&'a CancellationToken);
    impl Drop for CancelOnDrop<'_> {
        fn drop(&mut self) {
            self.0.cancel();
        }
    }

    impl ScopedExecutor for ThreadExecutor {
        fn race<T: Send, E: Send>(
            &self,
            config: HedgeConfig,
            context: Context<'_>,
            operation: impl Fn(Context<'_>) -> Outcome<T, E> + Sync,
            accept: impl Fn(&Outcome<T, E>) -> bool,
        ) -> Outcome<T, E> {
            let operation = &operation;
            let cancellation = &StopWorkers {
                parent: context,
                winner: CancellationToken::with_capacity(0),
            };
            thread::scope(|scope| {
                let _cancel = CancelOnDrop(&cancellation.winner);
                let bound = usize::try_from(config.max_parallel).unwrap_or(usize::MAX);
                // At most max_parallel workers exist, each producing exactly one message.
                let (send, receive) = mpsc::channel();
                let mut active = Vec::new();
                let mut last = None;
                let mut launched = 0;
                let mut due = Some(context.now());
                loop {
                    context.check()?;
                    if launched < config.max_attempts
                        && active.len() < bound
                        && due.is_some_and(|time| context.now() >= time)
                    {
                        launched += 1;
                        let mut child = context.with_signal(cancellation);
                        child.hedge = launched;
                        if launched > 1 {
                            child.emit(Event::Hedge { attempt: launched });
                        }
                        let sender = send.clone();
                        let worker = thread::Builder::new()
                            .spawn_scoped(scope, move || {
                                let outcome =
                                    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                                        operation(child)
                                    }));
                                let _ = sender.send((child.hedge, outcome));
                            })
                            .map_err(|_| Stop::StatePoisoned)?;
                        active.push((launched, worker));
                        due = context.now().checked_add(config.delay);
                    }
                    if active.is_empty() && (launched == config.max_attempts || due.is_none()) {
                        return exhausted(launched, last);
                    }
                    let mut wait = Duration::from_millis(50);
                    if let Some(time) =
                        due.filter(|_| launched < config.max_attempts && active.len() < bound)
                    {
                        wait = wait.min(time.saturating_sub(context.now()));
                    }
                    if let Some(deadline) = context.deadline() {
                        wait = wait.min(deadline.saturating_sub(context.now()));
                    }
                    if let Ok((id, outcome)) = receive.recv_timeout(wait) {
                        if let Some(index) = active.iter().position(|(worker, _)| *worker == id) {
                            let (_, worker) = active.swap_remove(index);
                            if let Err(panic) = worker.join() {
                                std::panic::resume_unwind(panic);
                            }
                        }
                        let result =
                            outcome.unwrap_or_else(|panic| std::panic::resume_unwind(panic));
                        context.check()?;
                        if accept(&result) {
                            return result;
                        }
                        last = Some(result);
                    }
                }
            })
        }
    }

    impl<P> Hedge<P> {
        /// Execute synchronous hedges using a scoped adapter and the shared execution budget.
        pub fn execute<T: Send, E: Send>(
            &self,
            context: Context<'_>,
            executor: &impl ScopedExecutor,
            operation: impl Fn(Context<'_>) -> Result<T, E> + Sync,
        ) -> Outcome<T, E>
        where
            P: Accept<T, E>,
        {
            executor.race(
                self.config,
                context,
                |ctx| {
                    ctx.reserve()?;
                    let result = operation(ctx).map_err(crate::Error::Operation);
                    ctx.check()?;
                    result
                },
                |result| self.accept.accepts(result),
            )
        }
    }
}

#[cfg(feature = "threaded")]
pub use threaded::{ScopedExecutor, ThreadExecutor};
