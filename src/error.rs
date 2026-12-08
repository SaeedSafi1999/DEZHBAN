use core::fmt;

/// Invalid policy or execution configuration.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ConfigError(pub &'static str);

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0)
    }
}

impl core::error::Error for ConfigError {}

/// Why framework-controlled execution stopped.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum Stop {
    Timeout,
    CircuitOpen,
    RateLimited,
    BulkheadRejected,
    QueueTimeout,
    Cancelled,
    BudgetExhausted,
    RetryBudgetExhausted,
    WaitQueueFull,
    InvalidConfiguration(ConfigError),
    StatePoisoned,
}

impl From<ConfigError> for Stop {
    fn from(error: ConfigError) -> Self {
        Self::InvalidConfiguration(error)
    }
}

impl fmt::Display for Stop {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Timeout => f.write_str("execution deadline expired"),
            Self::CircuitOpen => f.write_str("circuit is open"),
            Self::RateLimited => f.write_str("rate limit exceeded"),
            Self::BulkheadRejected => f.write_str("bulkhead rejected admission"),
            Self::QueueTimeout => f.write_str("admission deadline expired"),
            Self::Cancelled => f.write_str("execution cancelled"),
            Self::BudgetExhausted => f.write_str("execution budget exhausted"),
            Self::RetryBudgetExhausted => f.write_str("retry budget exhausted"),
            Self::WaitQueueFull => f.write_str("wait queue is full"),
            Self::InvalidConfiguration(error) => error.fmt(f),
            Self::StatePoisoned => f.write_str("shared policy state poisoned"),
        }
    }
}

impl core::error::Error for Stop {}

/// The terminal observation underlying retry or fallback diagnostics.
#[derive(Debug, PartialEq, Eq)]
pub enum Cause<T, E> {
    Rejected(T),
    Operation(E),
    Stopped(Stop),
}

/// Typed execution failure. The success type is retained for result-based policies.
#[derive(Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Error<T, E> {
    Operation(E),
    Stopped(Stop),
    RetryExhausted {
        attempts: u32,
        last: Cause<T, E>,
    },
    #[cfg(feature = "alloc")]
    RetryFailed {
        attempts: u32,
        last: alloc::boxed::Box<Self>,
    },
    HedgeExhausted {
        attempts: u32,
        last: Option<Cause<T, E>>,
    },
    FallbackFailed {
        original: Cause<T, E>,
        fallback: E,
    },
    #[cfg(feature = "alloc")]
    FallbackChainFailed {
        original: alloc::boxed::Box<Self>,
        fallback: E,
    },
}

/// Result of a pipeline or strategy invocation.
pub type Outcome<T, E> = Result<T, Error<T, E>>;

impl<T, E> From<Stop> for Error<T, E> {
    fn from(stop: Stop) -> Self {
        Self::Stopped(stop)
    }
}

impl<T, E> Error<T, E> {
    pub(crate) fn cause(outcome: Outcome<T, E>) -> Cause<T, E> {
        match outcome {
            Ok(value) => Cause::Rejected(value),
            Err(
                Self::Operation(error)
                | Self::FallbackFailed {
                    fallback: error, ..
                },
            ) => Cause::Operation(error),
            Err(Self::Stopped(stop)) => Cause::Stopped(stop),
            Err(Self::RetryExhausted { last, .. }) => last,
            Err(Self::HedgeExhausted { last, .. }) => {
                last.unwrap_or(Cause::Stopped(Stop::BudgetExhausted))
            }
            #[cfg(feature = "alloc")]
            Err(Self::RetryFailed { last, .. }) => Self::cause(Err(*last)),
            #[cfg(feature = "alloc")]
            Err(Self::FallbackChainFailed { fallback, .. }) => Cause::Operation(fallback),
        }
    }
}

impl<T, E: fmt::Display> fmt::Display for Error<T, E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Operation(error) => write!(f, "operation failed: {error}"),
            Self::Stopped(stop) => stop.fmt(f),
            Self::RetryExhausted { attempts, .. } => {
                write!(f, "retry exhausted after {attempts} attempts")
            }
            #[cfg(feature = "alloc")]
            Self::RetryFailed { attempts, last } => {
                write!(f, "retry exhausted after {attempts} attempts: {last}")
            }
            Self::HedgeExhausted { attempts, .. } => {
                write!(f, "hedging exhausted after {attempts} attempts")
            }
            Self::FallbackFailed { fallback, .. } => write!(f, "fallback failed: {fallback}"),
            #[cfg(feature = "alloc")]
            Self::FallbackChainFailed { fallback, .. } => write!(f, "fallback failed: {fallback}"),
        }
    }
}

impl<T: fmt::Debug, E: core::error::Error + 'static> core::error::Error for Error<T, E> {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        match self {
            Self::Operation(error)
            | Self::FallbackFailed {
                fallback: error, ..
            } => Some(error),
            Self::Stopped(stop) => Some(stop),
            Self::RetryExhausted {
                last: Cause::Operation(error),
                ..
            }
            | Self::HedgeExhausted {
                last: Some(Cause::Operation(error)),
                ..
            } => Some(error),
            #[cfg(feature = "alloc")]
            Self::RetryFailed { last, .. } => last.source(),
            #[cfg(feature = "alloc")]
            Self::FallbackChainFailed { fallback, .. } => Some(fallback),
            Self::RetryExhausted { .. } | Self::HedgeExhausted { .. } => None,
        }
    }
}
