//! Optional run-time selection of layers. Static pipelines use the generic builder.

use crate::{AsyncStrategy, AsyncTimer, Context, Error, Outcome, Sleeper, Strategy};
use alloc::{boxed::Box, vec::Vec};
use core::{future::Future, pin::Pin};

type Next<'a, 'ctx, T, E> = dyn Fn(Context<'ctx>) -> Outcome<T, E> + 'a;

trait SyncLayer<T, E, S> {
    fn run<'ctx>(
        &self,
        context: Context<'ctx>,
        sleeper: &S,
        next: &Next<'_, 'ctx, T, E>,
    ) -> Outcome<T, E>;
}

impl<T, E, S: Sleeper, P: Strategy<T, E>> SyncLayer<T, E, S> for P {
    fn run<'ctx>(
        &self,
        context: Context<'ctx>,
        sleeper: &S,
        next: &Next<'_, 'ctx, T, E>,
    ) -> Outcome<T, E> {
        Strategy::run(self, context, sleeper, next)
    }
}

/// A reusable configuration-selected pipeline with synchronous layers.
pub struct DynamicPipeline<'p, T, E, S> {
    name: Option<&'static str>,
    layers: Vec<Box<dyn SyncLayer<T, E, S> + Send + Sync + 'p>>,
}

impl<'p, T, E, S: Sleeper> DynamicPipeline<'p, T, E, S> {
    pub fn new(name: Option<&'static str>) -> Self {
        Self {
            name,
            layers: Vec::new(),
        }
    }

    /// Append the next innermost layer.
    pub fn push(&mut self, strategy: impl Strategy<T, E> + Send + Sync + 'p) {
        self.layers.push(Box::new(strategy));
    }

    pub fn execute<'ctx>(
        &self,
        mut context: Context<'ctx>,
        sleeper: &S,
        operation: impl Fn(Context<'ctx>) -> Result<T, E>,
    ) -> Outcome<T, E> {
        if self.name.is_some() {
            context.name = self.name;
        }
        let start = context.event_start();
        let result = context.check().map_err(Error::from).and_then(|()| {
            self.visit(0, context, sleeper, &|ctx| {
                ctx.reserve()?;
                operation(ctx).map_err(Error::Operation)
            })
        });
        crate::pipeline::report(
            context,
            start,
            context.check().map_err(Error::from).and(result),
        )
    }

    fn visit<'ctx>(
        &self,
        index: usize,
        context: Context<'ctx>,
        sleeper: &S,
        operation: &Next<'_, 'ctx, T, E>,
    ) -> Outcome<T, E> {
        if let Some(layer) = self.layers.get(index) {
            layer.run(context, sleeper, &|ctx| {
                self.visit(index + 1, ctx, sleeper, operation)
            })
        } else {
            operation(context)
        }
    }
}

type Boxed<'a, T, E> = Pin<Box<dyn Future<Output = Outcome<T, E>> + 'a>>;
type AsyncNext<'a, 'ctx, T, E> = dyn Fn(Context<'ctx>) -> Boxed<'a, T, E> + 'a;

trait AsyncLayer<T, E, A> {
    fn run<'a, 'ctx: 'a>(
        &'a self,
        context: Context<'ctx>,
        timer: &'a A,
        next: &'a AsyncNext<'a, 'ctx, T, E>,
    ) -> Boxed<'a, T, E>;
}

impl<T, E, A: AsyncTimer, P: AsyncStrategy<T, E>> AsyncLayer<T, E, A> for P {
    fn run<'a, 'ctx: 'a>(
        &'a self,
        context: Context<'ctx>,
        timer: &'a A,
        next: &'a AsyncNext<'a, 'ctx, T, E>,
    ) -> Boxed<'a, T, E> {
        Box::pin(self.run_async(context, timer, next))
    }
}

/// An asynchronous pipeline whose layers can be selected at runtime.
pub struct DynamicAsyncPipeline<'p, T, E, A> {
    name: Option<&'static str>,
    layers: Vec<Box<dyn AsyncLayer<T, E, A> + Send + Sync + 'p>>,
}

impl<'p, T, E, A: AsyncTimer> DynamicAsyncPipeline<'p, T, E, A> {
    pub fn new(name: Option<&'static str>) -> Self {
        Self {
            name,
            layers: Vec::new(),
        }
    }

    /// Append the next innermost layer.
    pub fn push(&mut self, strategy: impl AsyncStrategy<T, E> + Send + Sync + 'p) {
        self.layers.push(Box::new(strategy));
    }

    pub async fn execute<'a, 'ctx: 'a, Fut: Future<Output = Result<T, E>> + 'a>(
        &'a self,
        mut context: Context<'ctx>,
        timer: &'a A,
        operation: impl Fn(Context<'ctx>) -> Fut + 'a,
    ) -> Outcome<T, E> {
        if self.name.is_some() {
            context.name = self.name;
        }
        let start = context.event_start();
        let operation = &operation;
        let next = |ctx: Context<'ctx>| -> Boxed<'_, T, E> {
            Box::pin(async move {
                ctx.reserve()?;
                operation(ctx).await.map_err(Error::Operation)
            })
        };
        let result =
            crate::runtime::interruptible(context, timer, self.visit(0, context, timer, &next))
                .await
                .unwrap_or_else(|stop| Err(stop.into()));
        crate::pipeline::report(context, start, result)
    }

    fn visit<'a, 'ctx: 'a>(
        &'a self,
        index: usize,
        context: Context<'ctx>,
        timer: &'a A,
        operation: &'a AsyncNext<'a, 'ctx, T, E>,
    ) -> Boxed<'a, T, E> {
        Box::pin(async move {
            if let Some(layer) = self.layers.get(index) {
                let next = |ctx| self.visit(index + 1, ctx, timer, operation);
                layer.run(context, timer, &next).await
            } else {
                operation(context).await
            }
        })
    }
}
