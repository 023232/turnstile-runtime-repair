//! A bounded cooperative executor. Dispatchers reserve work in small batches
//! and may hand the batches to other threads.

#![forbid(unsafe_code)]

use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Weak};
use std::task::{Wake, Waker};

mod engine;

use engine::{Claim, Core};

type Job = Pin<Box<dyn Future<Output = ()> + Send + 'static>>;

/// Unique within a runtime, including after slot reuse.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Id {
    pub slot: usize,
    pub generation: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Phase {
    Ready,
    Reserved,
    Polling,
    Cancelling,
    Idle,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    Pending,
    Ready,
    Cancelled,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Report {
    pub id: Id,
    pub outcome: Outcome,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Stats {
    pub active: usize,
    pub ready: usize,
}

#[derive(Debug)]
struct Signal {
    owner: Weak<Core>,
    id: Id,
}

impl Wake for Signal {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        if let Some(core) = self.owner.upgrade() {
            core.notify(self.id);
        }
    }
}

/// A handle and its wakers have a weak link to the executor.
#[derive(Clone, Debug)]
pub struct Task(Arc<Signal>);

impl Task {
    pub fn id(&self) -> Id {
        self.0.id
    }

    pub fn phase(&self) -> Option<Phase> {
        self.0.owner.upgrade()?.phase(self.id())
    }

    pub fn cancel(&self) -> bool {
        self.0.owner.upgrade().is_some_and(|c| c.cancel(self.id()))
    }

    pub fn waker(&self) -> Waker {
        Waker::from(self.0.clone())
    }
}

#[derive(Clone)]
pub struct Runtime(Arc<Core>);

impl Runtime {
    pub fn new(capacity: usize) -> Self {
        Self(Arc::new(Core::new(capacity)))
    }

    pub fn try_spawn<F>(&self, future: F) -> Option<Task>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        self.0.spawn(Box::pin(future))
    }

    pub fn stats(&self) -> Stats {
        self.0.stats()
    }

    /// Reserve at most `limit` ready tasks in FIFO order.
    pub fn batch(&self, limit: usize) -> Batch {
        Batch {
            core: self.0.clone(),
            claims: self.0.reserve(limit),
        }
    }
}

/// Each call to `next` polls at most one live reservation.
/// Dropping the batch returns unconsumed reservations.
#[must_use]
pub struct Batch {
    core: Arc<Core>,
    claims: VecDeque<Claim>,
}

impl Iterator for Batch {
    type Item = Report;

    fn next(&mut self) -> Option<Report> {
        while let Some(claim) = self.claims.pop_front() {
            if let Some(report) = self.core.run(claim) {
                return Some(report);
            }
        }
        None
    }
}

impl Drop for Batch {
    fn drop(&mut self) {
        self.core.release(std::mem::take(&mut self.claims));
    }
}
