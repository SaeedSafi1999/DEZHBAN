//! Relative and absolute deadlines with cooperative synchronous cancellation.

use crate::{AsyncStrategy, AsyncTimer, Context, Outcome, Sleeper, Stop, Strategy};
use core::{future::Future, time::Duration};

/// This deadline limits all layers inside it, including their waiting time.
#[derive(Clone, Copy, Debug)]
pub enum Timeout {
    After(Duration),
    At(Duration),
}

impl Timeout {
    pub const fn after(duration: Duration) -> Self {
        Self::After(duration)
    }
    pub const fn at(deadline: Duration) -> Self {
        Self::At(deadline)
    }

    fn scope<'a>(self, context: Context<'a>) -> Result<Context<'a>, Stop> {
        Ok(match self {
            Self::After(duration) => context.with_timeout(duration)?,
            Self::At(deadline) => context.with_deadline(deadline),
        })
    }
}

impl<T, E> Strategy<T, E> for Timeout {
    fn run<'a>(
        &self,
        context: Context<'a>,
        _: &impl Sleeper,
        next: impl Fn(Context<'a>) -> Outcome<T, E>,
    ) -> Outcome<T, E> {
        let context = self.scope(context)?;
        context.check()?;
        let result = next(context);
        context.check()?;
        result
    }
}

impl<T, E> AsyncStrategy<T, E> for Timeout {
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
        let context = self.scope(context)?;
        context.check()?;
        crate::runtime::interruptible(context, timer, next(context)).await?
    }
}
