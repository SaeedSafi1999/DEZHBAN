//! Conditional synchronous and asynchronous recovery.

use crate::{AsyncStrategy, AsyncTimer, Context, Error, Outcome, Sleeper, Strategy};
use core::future::Future;

/// Predicate-driven recovery. Compose several layers for a chain.
pub struct Fallback<P, F> {
    predicate: P,
    recover: F,
}

impl<P, F> Fallback<P, F> {
    pub const fn new(predicate: P, recover: F) -> Self {
        Self { predicate, recover }
    }
}

fn failed<T, E>(original: Outcome<T, E>, fallback: E) -> Error<T, E> {
    #[cfg(feature = "alloc")]
    {
        if let Err(
            error @ (Error::FallbackFailed { .. }
            | Error::FallbackChainFailed { .. }
            | Error::RetryExhausted { .. }
            | Error::HedgeExhausted { .. }
            | Error::RetryFailed { .. }),
        ) = original
        {
            return Error::FallbackChainFailed {
                original: alloc::boxed::Box::new(error),
                fallback,
            };
        }
    }
    Error::FallbackFailed {
        original: Error::cause(original),
        fallback,
    }
}

impl<T, E, P, F> Strategy<T, E> for Fallback<P, F>
where
    P: for<'a> Fn(&Outcome<T, E>, Context<'a>) -> bool,
    F: for<'a> Fn(Context<'a>) -> Result<T, E>,
{
    fn run<'a>(
        &self,
        context: Context<'a>,
        _: &impl Sleeper,
        next: impl Fn(Context<'a>) -> Outcome<T, E>,
    ) -> Outcome<T, E> {
        let original = next(context);
        context.check()?;
        if !(self.predicate)(&original, context) {
            return original;
        }
        context.reserve()?;
        (self.recover)(context).map_err(|error| failed(original, error))
    }
}

impl<T, E, P, F, G> AsyncStrategy<T, E> for Fallback<P, F>
where
    P: for<'a> Fn(&Outcome<T, E>, Context<'a>) -> bool,
    F: for<'a> Fn(Context<'a>) -> G,
    G: Future<Output = Result<T, E>>,
{
    async fn run_async<'a, N, Fut>(
        &self,
        context: Context<'a>,
        _: &impl AsyncTimer,
        next: N,
    ) -> Outcome<T, E>
    where
        N: Fn(Context<'a>) -> Fut,
        Fut: Future<Output = Outcome<T, E>>,
    {
        let original = next(context).await;
        context.check()?;
        if !(self.predicate)(&original, context) {
            return original;
        }
        context.reserve()?;
        (self.recover)(context)
            .await
            .map_err(|error| failed(original, error))
    }
}
