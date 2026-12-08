use dezhban::{AsyncTimer, Clock, Context, Sleeper};
use std::{
    collections::HashMap,
    future::{Future, poll_fn},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    task::{Context as TaskContext, Poll, Wake, Waker},
    time::Duration,
};

#[derive(Default)]
pub struct Fake {
    now: AtomicU64,
    next: AtomicUsize,
    waiters: Mutex<HashMap<usize, (Duration, Waker)>>,
}

impl Fake {
    pub fn advance(&self, moment: Duration) {
        let nanos = u64::try_from(moment.as_nanos()).unwrap();
        self.now.fetch_max(nanos, Ordering::SeqCst);
        let mut ready = Vec::new();
        self.waiters.lock().unwrap().retain(|_, (deadline, waker)| {
            if *deadline <= moment {
                ready.push(waker.clone());
                false
            } else {
                true
            }
        });
        ready.into_iter().for_each(Waker::wake);
    }

    pub fn waiters(&self) -> usize {
        self.waiters.lock().unwrap().len()
    }
}

impl Clock for Fake {
    fn now(&self) -> Duration {
        Duration::from_nanos(self.now.load(Ordering::SeqCst))
    }
}

impl Sleeper for Fake {
    fn sleep_until(&self, _: Context<'_>, deadline: Duration) {
        self.advance(deadline);
    }
}

struct Ticket<'a>(&'a Fake, usize);

impl Drop for Ticket<'_> {
    fn drop(&mut self) {
        self.0.waiters.lock().unwrap().remove(&self.1);
    }
}

impl AsyncTimer for Fake {
    async fn sleep_until(&self, deadline: Duration) {
        let ticket = Ticket(self, self.next.fetch_add(1, Ordering::SeqCst));
        poll_fn(|cx| {
            let mut waiters = self.waiters.lock().unwrap();
            if self.now() >= deadline {
                Poll::Ready(())
            } else {
                waiters.insert(ticket.1, (deadline, cx.waker().clone()));
                Poll::Pending
            }
        })
        .await;
        drop(ticket);
    }
}

#[derive(Default)]
pub struct Signals(AtomicUsize);

impl Signals {
    pub fn count(&self) -> usize {
        self.0.load(Ordering::SeqCst)
    }

    pub fn waker(self: &Arc<Self>) -> Waker {
        Waker::from(self.clone())
    }
}

impl Wake for Signals {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

pub fn poll<F: Future>(future: std::pin::Pin<&mut F>, waker: &Waker) -> Poll<F::Output> {
    future.poll(&mut TaskContext::from_waker(waker))
}

pub const fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}
