//! Bounded TTL/LRU cache with optional cancellation-safe single-flight fills.

use crate::{
    AsyncStrategy, AsyncTimer, ConfigError, Context, Event, Outcome, Sleeper, Stop, Strategy,
    admission::{Admission, Gate},
};
use core::{future::Future, time::Duration};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

/// A caller-defined, fixed-size cache key. Equal keys share cached values and flights.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct CacheKey(pub u128);

#[derive(Clone, Copy, Debug)]
pub struct CacheConfig {
    pub capacity: usize,
    pub ttl: Duration,
    pub single_flight: Option<SingleFlight>,
}

#[derive(Clone, Copy, Debug)]
pub struct SingleFlight {
    pub keys: usize,
    pub waiters_per_key: usize,
    pub wait_timeout: Duration,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CacheStats {
    pub hits: u64,
    pub misses: u64,
    pub expirations: u64,
    pub evictions: u64,
    pub coalesced: u64,
}

struct Entry<V> {
    value: Arc<V>,
    inserted: Duration,
    previous: Option<CacheKey>,
    next: Option<CacheKey>,
}

struct FlightState<V> {
    done: bool,
    value: Option<Arc<V>>,
}
type Flight<V> = Gate<FlightState<V>>;

struct State<V> {
    entries: HashMap<CacheKey, Entry<V>>,
    flights: HashMap<CacheKey, Arc<Flight<V>>>,
    newest: Option<CacheKey>,
    oldest: Option<CacheKey>,
    stats: CacheStats,
    last: Duration,
}

impl<V> State<V> {
    fn remove(&mut self, key: CacheKey) -> Option<Entry<V>> {
        let entry = self.entries.remove(&key)?;
        if let Some(previous) = entry.previous {
            if let Some(neighbor) = self.entries.get_mut(&previous) {
                neighbor.next = entry.next;
            }
        } else {
            self.newest = entry.next;
        }
        if let Some(next) = entry.next {
            if let Some(neighbor) = self.entries.get_mut(&next) {
                neighbor.previous = entry.previous;
            }
        } else {
            self.oldest = entry.previous;
        }
        Some(entry)
    }

    fn attach(&mut self, key: CacheKey, mut entry: Entry<V>) {
        entry.previous = None;
        entry.next = self.newest;
        if let Some(newest) = self.newest {
            if let Some(first) = self.entries.get_mut(&newest) {
                first.previous = Some(key);
            }
        } else {
            self.oldest = Some(key);
        }
        self.newest = Some(key);
        self.entries.insert(key, entry);
    }

    fn lookup(
        &mut self,
        key: CacheKey,
        now: Duration,
        ttl: Duration,
    ) -> (Option<Arc<V>>, Option<Entry<V>>) {
        self.last = self.last.max(now);
        let entry = self.remove(key);
        if let Some(entry) = entry {
            if self.last.saturating_sub(entry.inserted) < ttl {
                let value = entry.value.clone();
                self.attach(key, entry);
                self.stats.hits = self.stats.hits.saturating_add(1);
                return (Some(value), None);
            }
            self.stats.expirations = self.stats.expirations.saturating_add(1);
            self.stats.misses = self.stats.misses.saturating_add(1);
            return (None, Some(entry));
        }
        self.stats.misses = self.stats.misses.saturating_add(1);
        (None, None)
    }

    fn insert(
        &mut self,
        key: CacheKey,
        value: Arc<V>,
        now: Duration,
        capacity: usize,
    ) -> Option<Entry<V>> {
        self.last = self.last.max(now);
        let mut removed = self.remove(key);
        if removed.is_none() && self.entries.len() >= capacity {
            if let Some(oldest) = self.oldest {
                removed = self.remove(oldest);
                self.stats.evictions = self.stats.evictions.saturating_add(1);
            }
        }
        self.attach(
            key,
            Entry {
                value,
                inserted: self.last,
                previous: None,
                next: None,
            },
        );
        removed
    }
}

/// Concurrent cache sharing values by reference count. Use one clock domain per cache.
pub struct Cache<V> {
    config: CacheConfig,
    state: Mutex<State<V>>,
}

enum Access<'a, V> {
    Hit(Arc<V>),
    Untracked,
    Lead(Leader<'a, V>),
    Follow(Arc<Flight<V>>),
}

impl<V> Cache<V> {
    pub fn new(config: CacheConfig) -> Result<Self, ConfigError> {
        if config.capacity == 0
            || config.ttl.is_zero()
            || config.single_flight.is_some_and(|flight| {
                flight.keys == 0 || flight.waiters_per_key == 0 || flight.wait_timeout.is_zero()
            })
        {
            return Err(ConfigError("invalid cache or single-flight bounds"));
        }
        Ok(Self {
            config,
            state: Mutex::new(State {
                entries: HashMap::new(),
                flights: HashMap::new(),
                newest: None,
                oldest: None,
                stats: CacheStats::default(),
                last: Duration::ZERO,
            }),
        })
    }

    /// Read a live entry and mark it most recently used. Expire a stale entry lazily.
    pub fn get(&self, key: CacheKey, now: Duration) -> Result<Option<Arc<V>>, Stop> {
        let (value, removed) =
            self.state
                .lock()
                .map_err(|_| Stop::StatePoisoned)?
                .lookup(key, now, self.config.ttl);
        drop(removed);
        Ok(value)
    }

    /// Store a shared value and satisfy followers waiting on this key.
    pub fn insert(&self, key: CacheKey, value: Arc<V>, now: Duration) -> Result<(), Stop> {
        let mut state = self.state.lock().map_err(|_| Stop::StatePoisoned)?;
        let removed = state.insert(key, value.clone(), now, self.config.capacity);
        let flight = state.flights.remove(&key);
        drop(state);
        if let Some(flight) = flight {
            complete(&flight, Some(value));
        }
        drop(removed);
        Ok(())
    }

    /// Remove an entry and fence out any tracked in-flight fill.
    pub fn invalidate(&self, key: CacheKey) -> Result<bool, Stop> {
        let mut state = self.state.lock().map_err(|_| Stop::StatePoisoned)?;
        let removed = state.remove(key);
        let flight = state.flights.remove(&key);
        drop(state);
        let existed = removed.is_some() || flight.is_some();
        if let Some(flight) = flight {
            complete(&flight, None);
        }
        drop(removed);
        Ok(existed)
    }

    pub fn stats(&self) -> Result<CacheStats, Stop> {
        Ok(self.state.lock().map_err(|_| Stop::StatePoisoned)?.stats)
    }

    /// Cache successful shared values for a context-derived key when the predicate accepts them.
    pub fn layer<K, P>(&self, key: K, cache_if: P) -> CacheLayer<'_, V, K, P>
    where
        K: Fn(Context<'_>) -> CacheKey,
        P: Fn(&V) -> bool,
    {
        CacheLayer {
            cache: self,
            key,
            cache_if,
        }
    }

    fn access(&self, key: CacheKey, now: Duration) -> Result<Access<'_, V>, Stop> {
        let mut state = self.state.lock().map_err(|_| Stop::StatePoisoned)?;
        let (value, removed) = state.lookup(key, now, self.config.ttl);
        let access = if let Some(value) = value {
            Ok(Access::Hit(value))
        } else if let Some(config) = self.config.single_flight {
            if let Some(flight) = state.flights.get(&key).cloned() {
                state.stats.coalesced = state.stats.coalesced.saturating_add(1);
                Ok(Access::Follow(flight))
            } else if state.flights.len() == config.keys {
                Err(Stop::WaitQueueFull)
            } else {
                let flight = Arc::new(Gate::new(
                    FlightState {
                        done: false,
                        value: None,
                    },
                    config.waiters_per_key,
                    false,
                    Stop::WaitQueueFull,
                ));
                state.flights.insert(key, flight.clone());
                Ok(Access::Lead(Leader {
                    cache: self,
                    key,
                    flight,
                }))
            }
        } else {
            Ok(Access::Untracked)
        };
        drop(state);
        drop(removed);
        access
    }
}

fn complete<V>(flight: &Flight<V>, value: Option<Arc<V>>) {
    let _ = flight.update(|state| {
        state.done = true;
        state.value = value;
    });
}

fn ready<V>(state: &mut FlightState<V>, _: Duration, _: u32) -> Result<Admission, Stop> {
    if state.done {
        Ok(Admission::Granted)
    } else {
        Ok(Admission::Wait(None))
    }
}

struct Leader<'a, V> {
    cache: &'a Cache<V>,
    key: CacheKey,
    flight: Arc<Flight<V>>,
}

impl<V> Leader<'_, V> {
    fn publish(&self, now: Duration, value: Arc<V>) -> Result<(), Stop> {
        let mut state = self.cache.state.lock().map_err(|_| Stop::StatePoisoned)?;
        if !state
            .flights
            .get(&self.key)
            .is_some_and(|flight| Arc::ptr_eq(flight, &self.flight))
        {
            return Ok(());
        }
        let removed = state.insert(self.key, value.clone(), now, self.cache.config.capacity);
        let _owned = state.flights.remove(&self.key);
        drop(state);
        complete(&self.flight, Some(value));
        drop(removed);
        Ok(())
    }
}

impl<V> Drop for Leader<'_, V> {
    fn drop(&mut self) {
        let mut state = self
            .cache
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if state
            .flights
            .get(&self.key)
            .is_some_and(|flight| Arc::ptr_eq(flight, &self.flight))
        {
            let _owned = state.flights.remove(&self.key);
            drop(state);
            complete(&self.flight, None);
        }
    }
}

/// Cache middleware. An unsuccessful fill wakes followers to select a new leader.
pub struct CacheLayer<'a, V, K, P> {
    cache: &'a Cache<V>,
    key: K,
    cache_if: P,
}

impl<V, E, K: Fn(Context<'_>) -> CacheKey, P: Fn(&V) -> bool> Strategy<Arc<V>, E>
    for CacheLayer<'_, V, K, P>
{
    fn run<'a>(
        &self,
        context: Context<'a>,
        _: &impl Sleeper,
        next: impl Fn(Context<'a>) -> Outcome<Arc<V>, E>,
    ) -> Outcome<Arc<V>, E> {
        let key = (self.key)(context);
        let mut wait_end = None;
        loop {
            context.check()?;
            match self.cache.access(key, context.now())? {
                Access::Hit(value) => {
                    context.emit(Event::CacheHit);
                    return Ok(value);
                }
                Access::Untracked => {
                    context.emit(Event::CacheMiss);
                    let result = next(context);
                    context.check()?;
                    if let Ok(value) = &result {
                        if (self.cache_if)(value) {
                            self.cache.insert(key, value.clone(), context.now())?;
                        }
                    }
                    return result;
                }
                Access::Lead(leader) => {
                    context.emit(Event::CacheMiss);
                    let result = next(context);
                    context.check()?;
                    if let Ok(value) = &result {
                        if (self.cache_if)(value) {
                            leader.publish(context.now(), value.clone())?;
                        }
                    }
                    return result;
                }
                Access::Follow(flight) => {
                    context.emit(Event::CacheMiss);
                    let timeout = follower_timeout(context, self.cache.config, &mut wait_end)?;
                    flight.take_blocking(context, 1, timeout, &ready::<V>, &|_, _| true)?;
                    if let Some(value) = flight.read(|state| state.value.clone())? {
                        return Ok(value);
                    }
                }
            }
        }
    }
}

fn follower_timeout(
    context: Context<'_>,
    config: CacheConfig,
    end: &mut Option<Duration>,
) -> Result<Duration, Stop> {
    let now = context.now();
    let deadline = if let Some(end) = *end {
        end
    } else {
        let timeout = config
            .single_flight
            .expect("flight implies configuration")
            .wait_timeout;
        let deadline = now
            .checked_add(timeout)
            .ok_or(ConfigError("cache wait deadline overflow"))?;
        *end = Some(deadline);
        deadline
    };
    if deadline <= now {
        Err(Stop::QueueTimeout)
    } else {
        Ok(deadline - now)
    }
}

impl<V, E, K: Fn(Context<'_>) -> CacheKey, P: Fn(&V) -> bool> AsyncStrategy<Arc<V>, E>
    for CacheLayer<'_, V, K, P>
{
    async fn run_async<'a, F, Fut>(
        &self,
        context: Context<'a>,
        timer: &impl AsyncTimer,
        next: F,
    ) -> Outcome<Arc<V>, E>
    where
        F: Fn(Context<'a>) -> Fut,
        Fut: Future<Output = Outcome<Arc<V>, E>>,
    {
        let key = (self.key)(context);
        let mut wait_end = None;
        loop {
            context.check()?;
            match self.cache.access(key, context.now())? {
                Access::Hit(value) => {
                    context.emit(Event::CacheHit);
                    return Ok(value);
                }
                Access::Untracked => {
                    context.emit(Event::CacheMiss);
                    let result = next(context).await;
                    context.check()?;
                    if let Ok(value) = &result {
                        if (self.cache_if)(value) {
                            self.cache.insert(key, value.clone(), context.now())?;
                        }
                    }
                    return result;
                }
                Access::Lead(leader) => {
                    context.emit(Event::CacheMiss);
                    let result = next(context).await;
                    context.check()?;
                    if let Ok(value) = &result {
                        if (self.cache_if)(value) {
                            leader.publish(context.now(), value.clone())?;
                        }
                    }
                    return result;
                }
                Access::Follow(flight) => {
                    context.emit(Event::CacheMiss);
                    let timeout = follower_timeout(context, self.cache.config, &mut wait_end)?;
                    flight
                        .take_async(context, timer, 1, timeout, &ready::<V>, &|_, _| true)
                        .await?;
                    if let Some(value) = flight.read(|state| state.value.clone())? {
                        return Ok(value);
                    }
                }
            }
        }
    }
}
