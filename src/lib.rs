#![forbid(unsafe_code)]
#![doc = "Dependency-free resilience policies for synchronous and asynchronous Rust."]
#![cfg_attr(feature = "std", doc = include_str!("../README.md"))]
#![cfg_attr(not(feature = "std"), no_std)]

#[cfg(feature = "alloc")]
extern crate alloc;

mod context;
#[cfg(feature = "alloc")]
pub mod dynamic;
mod error;
pub mod fallback;
mod pipeline;
pub mod retry;
mod runtime;
pub mod timeout;

#[cfg(feature = "std")]
mod admission;
#[cfg(feature = "std")]
pub mod breaker;
#[cfg(feature = "std")]
pub mod bulkhead;
#[cfg(feature = "std")]
pub mod cache;
#[cfg(feature = "alloc")]
pub mod hedge;
#[cfg(feature = "std")]
pub mod rate_limit;

pub use context::*;
pub use error::*;
pub use pipeline::*;
pub use runtime::*;
