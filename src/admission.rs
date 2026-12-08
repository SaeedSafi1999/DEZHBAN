use crate::{AsyncTimer, ConfigError, Context, Stop};
use core::{
    future::{Future, poll_fn},
    pin::pin,
    task::Poll,
    time::Duration,
};
use std::{
    collections::VecDeque,
    sync::{Arc, Condvar, Mutex, MutexGuard},
    task::Waker,
};

pub(crate) enum Admission {
    Granted,
    Wait(Option<Duration>),
}

struct Waiter {
    ticket: Arc<()>,
    weight: u32,
    waker: Option<Waker>,
}

struct State<S> {
    inner: S,
    queue: VecDeque<Waiter>,
    revision: u64,
}

pub(crate) struct Gate<S> {
    state: Mutex<State<S>>,
    changed: Condvar,
    capacity: usize,
    fifo: bool,
    rejected: Stop,
}

type Check<'a, S> = dyn Fn(&mut S, Duration, u32) -> Result<Admission, Stop> + 'a;
type Possible<'a, S> = dyn Fn(&S, u32) -> bool + 'a;

pub(crate) fn wake(waker: Waker) {
    // A custom waker must not prevent other waiters from observing the state change.
    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| waker.wake()));
}

impl<S> Gate<S> {
    pub(crate) fn new(inner: S, capacity: usize, fifo: bool, rejected: Stop) -> Self {
        Self {
            state: Mutex::new(State {
                inner,
                queue: VecDeque::new(),
                revision: 0,
            }),
            changed: Condvar::new(),
            capacity,
            fifo,
            rejected,
        }
    }

    fn lock(&self) -> Result<MutexGuard<'_, State<S>>, Stop> {
        self.state.lock().map_err(|_| Stop::StatePoisoned)
    }

    fn notification(&self, mut state: MutexGuard<'_, State<S>>) -> Notification<'_> {
        state.revision = state.revision.wrapping_add(1);
        let (head, wakers) = if self.fifo {
            (
                state
                    .queue
                    .front_mut()
                    .and_then(|waiter| waiter.waker.take()),
                Vec::new(),
            )
        } else {
            (
                None,
                state
                    .queue
                    .iter_mut()
                    .filter_map(|waiter| waiter.waker.take())
                    .collect(),
            )
        };
        drop(state);
        Notification {
            changed: &self.changed,
            head,
            wakers,
        }
    }

    fn changed(&self, state: MutexGuard<'_, State<S>>) {
        self.notification(state).send();
    }

    pub(crate) fn update<R>(&self, update: impl FnOnce(&mut S) -> R) -> Result<R, Stop> {
        let (result, notification) = self.change(update)?;
        notification.send();
        Ok(result)
    }

    pub(crate) fn change<R>(
        &self,
        update: impl FnOnce(&mut S) -> R,
    ) -> Result<(R, Notification<'_>), Stop> {
        let mut state = self.lock()?;
        let result = update(&mut state.inner);
        Ok((result, self.notification(state)))
    }

    pub(crate) fn release(&self, update: impl FnOnce(&mut S)) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        update(&mut state.inner);
        self.changed(state);
    }

    pub(crate) fn read<R>(&self, read: impl FnOnce(&S) -> R) -> Result<R, Stop> {
        self.lock().map(|state| read(&state.inner))
    }

    fn weight(weight: u32) -> Result<(), Stop> {
        if weight == 0 {
            Err(ConfigError("permit weight must be positive").into())
        } else {
            Ok(())
        }
    }

    pub(crate) fn try_take(
        &self,
        context: Context<'_>,
        weight: u32,
        admit: &Check<'_, S>,
    ) -> Result<(), Stop> {
        Self::weight(weight)?;
        context.check()?;
        let now = context.now();
        let mut state = self.lock()?;
        if self.fifo && !state.queue.is_empty() {
            return Err(self.rejected);
        }
        match admit(&mut state.inner, now, weight)? {
            Admission::Granted => Ok(()),
            Admission::Wait(_) => Err(self.rejected),
        }
    }

    fn probe(&self, probe: Probe<'_, '_, S>) -> Result<(Admission, u64), Stop> {
        let Probe {
            registration,
            now,
            weight,
            waker,
            admit,
            possible,
        } = probe;
        let mut state = self.lock()?;
        if !possible(&state.inner, weight) {
            return Err(self.rejected);
        }
        let eligible = !self.fifo
            || state
                .queue
                .iter()
                .find(|waiter| possible(&state.inner, waiter.weight))
                .is_none_or(|head| {
                    registration
                        .ticket
                        .as_ref()
                        .is_some_and(|ticket| Arc::ptr_eq(ticket, &head.ticket))
                });
        let admission = if eligible {
            admit(&mut state.inner, now, weight)?
        } else {
            Admission::Wait(None)
        };
        let revision = state.revision;
        if matches!(admission, Admission::Granted) {
            let removed = registration.remove(&mut state);
            if removed.is_some() {
                self.changed(state);
            } else {
                drop(state);
            }
            drop(removed);
            return Ok((admission, revision));
        }
        let old = if let Some(ticket) = &registration.ticket {
            let waiter = state
                .queue
                .iter_mut()
                .find(|waiter| Arc::ptr_eq(ticket, &waiter.ticket))
                .expect("registration owns its live queue entry");
            core::mem::replace(&mut waiter.waker, waker)
        } else {
            if state.queue.len() == self.capacity {
                return Err(Stop::WaitQueueFull);
            }
            let ticket = Arc::new(());
            state.queue.push_back(Waiter {
                ticket: ticket.clone(),
                weight,
                waker,
            });
            registration.ticket = Some(ticket);
            None
        };
        drop(state);
        drop(old);
        Ok((admission, revision))
    }

    pub(crate) fn take_blocking(
        &self,
        context: Context<'_>,
        weight: u32,
        queue_timeout: Duration,
        admit: &Check<'_, S>,
        possible: &Possible<'_, S>,
    ) -> Result<(), Stop> {
        Self::weight(weight)?;
        if queue_timeout.is_zero() {
            return self.try_take(context, weight, admit);
        }
        let until = context
            .now()
            .checked_add(queue_timeout)
            .ok_or(ConfigError("queue deadline overflow"))?;
        let mut registration = Registration {
            gate: self,
            ticket: None,
        };
        loop {
            let now = check(context, until)?;
            let (answer, revision) = self.probe(Probe {
                registration: &mut registration,
                now,
                weight,
                waker: None,
                admit,
                possible,
            })?;
            let Admission::Wait(next) = answer else {
                return Ok(());
            };
            let next = next
                .unwrap_or(until)
                .min(until)
                .min(context.deadline().unwrap_or(until));
            let chunk = if context.has_signal() {
                Duration::from_millis(50)
            } else {
                Duration::from_secs(60)
            };
            let duration = next.saturating_sub(context.now()).min(chunk);
            let guard = self.lock()?;
            drop(
                self.changed
                    .wait_timeout_while(guard, duration, |state| state.revision == revision)
                    .map_err(|_| Stop::StatePoisoned)?,
            );
        }
    }

    pub(crate) async fn take_async(
        &self,
        context: Context<'_>,
        timer: &impl AsyncTimer,
        weight: u32,
        queue_timeout: Duration,
        admit: &Check<'_, S>,
        possible: &Possible<'_, S>,
    ) -> Result<(), Stop> {
        Self::weight(weight)?;
        if queue_timeout.is_zero() {
            return self.try_take(context, weight, admit);
        }
        let until = context
            .now()
            .checked_add(queue_timeout)
            .ok_or(ConfigError("queue deadline overflow"))?;
        let mut registration = Registration {
            gate: self,
            ticket: None,
        };
        let work = async {
            loop {
                let now = check(context, until)?;
                let (answer, revision) = poll_fn(|cx| {
                    Poll::Ready(self.probe(Probe {
                        registration: &mut registration,
                        now,
                        weight,
                        waker: Some(cx.waker().clone()),
                        admit,
                        possible,
                    }))
                })
                .await?;
                let Admission::Wait(next) = answer else {
                    return Ok(());
                };
                let mut timer = pin!(timer.sleep_until(next.unwrap_or(until).min(until)));
                poll_fn(|cx| {
                    let waker = cx.waker().clone();
                    let Ok(mut state) = self.lock() else {
                        return Poll::Ready(());
                    };
                    if state.revision != revision {
                        return Poll::Ready(());
                    }
                    let waiter = state
                        .queue
                        .iter_mut()
                        .find(|waiter| {
                            registration
                                .ticket
                                .as_ref()
                                .is_some_and(|ticket| Arc::ptr_eq(ticket, &waiter.ticket))
                        })
                        .expect("registered queue entry");
                    let old = waiter.waker.replace(waker);
                    drop(state);
                    drop(old);
                    timer.as_mut().poll(cx)
                })
                .await;
            }
        };
        // A grant belongs to this caller as soon as the internal future returns Ready.
        crate::runtime::interrupt_before_ready(context, timer, work).await?
    }
}

fn check(context: Context<'_>, until: Duration) -> Result<Duration, Stop> {
    context.check()?;
    let now = context.now();
    if now >= until {
        Err(Stop::QueueTimeout)
    } else {
        Ok(now)
    }
}

struct Probe<'a, 'gate, S> {
    registration: &'a mut Registration<'gate, S>,
    now: Duration,
    weight: u32,
    waker: Option<Waker>,
    admit: &'a Check<'a, S>,
    possible: &'a Possible<'a, S>,
}

pub(crate) struct Notification<'a> {
    changed: &'a Condvar,
    head: Option<Waker>,
    wakers: Vec<Waker>,
}

impl Notification<'_> {
    pub(crate) fn send(self) {
        self.changed.notify_all();
        self.head.into_iter().chain(self.wakers).for_each(wake);
    }
}

struct Registration<'a, S> {
    gate: &'a Gate<S>,
    ticket: Option<Arc<()>>,
}

impl<S> Registration<'_, S> {
    fn remove(&mut self, state: &mut State<S>) -> Option<Waiter> {
        let ticket = self.ticket.take()?;
        let index = state
            .queue
            .iter()
            .position(|waiter| Arc::ptr_eq(&ticket, &waiter.ticket))?;
        state.queue.remove(index)
    }
}

impl<S> Drop for Registration<'_, S> {
    fn drop(&mut self) {
        if self.ticket.is_none() {
            return;
        }
        let mut state = self
            .gate
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let removed = self.remove(&mut state);
        self.gate.changed(state);
        drop(removed);
    }
}
