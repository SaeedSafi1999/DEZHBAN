use crate::{AsyncTimer, Completion, Context, Error, Event, Outcome, Sleeper, Stop};
use core::future::Future;

/// Pluggable synchronous middleware. The continuation may be called multiple times.
pub trait Strategy<T, E> {
    fn run<'a>(
        &self,
        context: Context<'a>,
        sleeper: &impl Sleeper,
        next: impl Fn(Context<'a>) -> Outcome<T, E>,
    ) -> Outcome<T, E>;
}

/// Pluggable asynchronous middleware with a statically dispatched continuation.
///
/// This trait supports local futures. Generic callers have no `Send` guarantee
/// on the returned future.
pub trait AsyncStrategy<T, E> {
    fn run_async<'a, F, Fut>(
        &self,
        context: Context<'a>,
        timer: &impl AsyncTimer,
        next: F,
    ) -> impl Future<Output = Outcome<T, E>>
    where
        F: Fn(Context<'a>) -> Fut,
        Fut: Future<Output = Outcome<T, E>>;
}

/// Identity strategy and starting point for the builder.
#[derive(Clone, Copy, Debug, Default)]
pub struct Identity;

impl<T, E> Strategy<T, E> for Identity {
    fn run<'a>(
        &self,
        context: Context<'a>,
        _: &impl Sleeper,
        next: impl Fn(Context<'a>) -> Outcome<T, E>,
    ) -> Outcome<T, E> {
        next(context)
    }
}

impl<T, E> AsyncStrategy<T, E> for Identity {
    fn run_async<'a, F, Fut>(
        &self,
        context: Context<'a>,
        _: &impl AsyncTimer,
        next: F,
    ) -> impl Future<Output = Outcome<T, E>>
    where
        F: Fn(Context<'a>) -> Fut,
        Fut: Future<Output = Outcome<T, E>>,
    {
        next(context)
    }
}

/// Two composed strategies. The first strategy surrounds the second.
pub struct Stack<A, B>(A, B);

impl<T, E, A: Strategy<T, E>, B: Strategy<T, E>> Strategy<T, E> for Stack<A, B> {
    fn run<'a>(
        &self,
        context: Context<'a>,
        sleeper: &impl Sleeper,
        next: impl Fn(Context<'a>) -> Outcome<T, E>,
    ) -> Outcome<T, E> {
        self.0
            .run(context, sleeper, |ctx| self.1.run(ctx, sleeper, &next))
    }
}

impl<T, E, A: AsyncStrategy<T, E>, B: AsyncStrategy<T, E>> AsyncStrategy<T, E> for Stack<A, B> {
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
        self.0
            .run_async(context, timer, |ctx| self.1.run_async(ctx, timer, &next))
            .await
    }
}

/// Enable a layer per execution using a context predicate.
pub struct When<S, P>(pub S, pub P);

impl<T, E, S: Strategy<T, E>, P: Fn(Context<'_>) -> bool> Strategy<T, E> for When<S, P> {
    fn run<'a>(
        &self,
        context: Context<'a>,
        sleeper: &impl Sleeper,
        next: impl Fn(Context<'a>) -> Outcome<T, E>,
    ) -> Outcome<T, E> {
        if (self.1)(context) {
            self.0.run(context, sleeper, next)
        } else {
            next(context)
        }
    }
}

impl<T, E, S: AsyncStrategy<T, E>, P: Fn(Context<'_>) -> bool> AsyncStrategy<T, E> for When<S, P> {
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
        if (self.1)(context) {
            self.0.run_async(context, timer, next).await
        } else {
            next(context).await
        }
    }
}

/// A reusable pipeline. The first added layer is outermost.
pub struct Pipeline<S = Identity> {
    strategy: S,
    name: Option<&'static str>,
}

/// Builds a statically dispatched pipeline.
pub struct Builder<S>(Pipeline<S>);

impl Pipeline {
    /// Start a static pipeline with no policies.
    pub fn builder() -> Builder<Identity> {
        Builder(Pipeline {
            strategy: Identity,
            name: None,
        })
    }
}

impl<S> Builder<S> {
    pub fn named(mut self, name: &'static str) -> Self {
        self.0.name = Some(name);
        self
    }

    /// Append the next innermost strategy.
    pub fn layer<N>(self, strategy: N) -> Builder<Stack<S, N>> {
        Builder(Pipeline {
            strategy: Stack(self.0.strategy, strategy),
            name: self.0.name,
        })
    }

    pub fn build(self) -> Pipeline<S> {
        self.0
    }
}

impl<S> Pipeline<S> {
    /// Run a synchronous operation. Deadlines are checked at cooperative boundaries.
    pub fn execute<'a, T, E>(
        &self,
        context: Context<'a>,
        sleeper: &impl Sleeper,
        operation: impl Fn(Context<'a>) -> Result<T, E>,
    ) -> Outcome<T, E>
    where
        S: Strategy<T, E>,
    {
        self.run(context, sleeper, |ctx| {
            ctx.reserve()?;
            let result = operation(ctx).map_err(Error::Operation);
            ctx.check()?;
            result
        })
    }

    /// Run an async operation with the supplied timer in the execution clock's domain.
    pub async fn execute_async<'a, T, E, F, Fut>(
        &self,
        context: Context<'a>,
        timer: &impl AsyncTimer,
        operation: F,
    ) -> Outcome<T, E>
    where
        S: AsyncStrategy<T, E>,
        F: Fn(Context<'a>) -> Fut,
        Fut: Future<Output = Result<T, E>>,
    {
        let operation = &operation;
        self.run_async(context, timer, |ctx| async move {
            ctx.reserve()?;
            operation(ctx).await.map_err(Error::Operation)
        })
        .await
    }

    fn entered<'a>(&self, mut context: Context<'a>) -> Context<'a> {
        if self.name.is_some() {
            context.name = self.name;
        }
        context
    }
}

pub(crate) fn report<T, E>(
    context: Context<'_>,
    start: Option<core::time::Duration>,
    outcome: Outcome<T, E>,
) -> Outcome<T, E> {
    if let Some(start) = start {
        context.emit(Event::Completed {
            elapsed: context.now().saturating_sub(start),
            result: completed(&outcome),
        });
    }
    outcome
}

fn completed<T, E>(result: &Outcome<T, E>) -> Completion {
    match result {
        Ok(_) => Completion::Success,
        Err(Error::Stopped(Stop::Timeout | Stop::QueueTimeout)) => Completion::Timeout,
        Err(Error::Stopped(Stop::Cancelled)) => Completion::Cancelled,
        Err(Error::Stopped(
            Stop::CircuitOpen
            | Stop::RateLimited
            | Stop::BulkheadRejected
            | Stop::BudgetExhausted
            | Stop::RetryBudgetExhausted
            | Stop::WaitQueueFull,
        )) => Completion::Rejected,
        Err(_) => Completion::Failure,
    }
}

impl<T, E, S: Strategy<T, E>> Strategy<T, E> for Pipeline<S> {
    fn run<'a>(
        &self,
        context: Context<'a>,
        sleeper: &impl Sleeper,
        next: impl Fn(Context<'a>) -> Outcome<T, E>,
    ) -> Outcome<T, E> {
        let context = self.entered(context);
        let start = context.event_start();
        let result = context
            .check()
            .map_err(Error::from)
            .and_then(|()| self.strategy.run(context, sleeper, next));
        let result = context.check().map_err(Error::from).and(result);
        report(context, start, result)
    }
}

impl<T, E, S: AsyncStrategy<T, E>> AsyncStrategy<T, E> for Pipeline<S> {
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
        let context = self.entered(context);
        let start = context.event_start();
        let result = crate::runtime::interruptible(
            context,
            timer,
            self.strategy.run_async(context, timer, next),
        )
        .await
        .unwrap_or_else(|stop| Err(stop.into()));
        report(context, start, result)
    }
}
