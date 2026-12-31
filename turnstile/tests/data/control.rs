use super::{Id, Job, Outcome, Phase, Report, Signal, Stats, Task};
use std::collections::{BTreeMap, VecDeque};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll};

pub(super) struct Core(Mutex<Table>);

// Only cancellation can invalidate a live reservation. Reuse changes the Id.
pub(super) struct Claim(Id);

// A ticket is the age of an event. Only Ready tickets are visible in the
// queue. A reservation holds its original ticket until polling begins.
#[derive(Clone, Copy)]
enum Stage {
    Idle,
    Ready(u64),
    Reserved(u64),
    Polling(Option<u64>),
    Cancelling,
}

struct Entry {
    task: Task,
    stage: Stage,
    // Exactly one poller owns the pinned job in Polling and Cancelling.
    // In every other live stage the table owns it.
    job: Option<Job>,
}

struct Table {
    slots: Vec<Option<Entry>>,
    free: Vec<usize>,
    ready: BTreeMap<u64, usize>,
    generation: u64,
    order: u64,
}

impl Table {
    fn lookup(&self, id: Id) -> Option<&Entry> {
        self.slots
            .get(id.slot)?
            .as_ref()
            .filter(|e| e.task.id() == id)
    }

    fn entry(&mut self, slot: usize) -> &mut Entry {
        self.slots[slot].as_mut().expect("occupied slot")
    }

    fn stamp(&mut self) -> u64 {
        self.order += 1;
        self.order
    }

    fn publish(&mut self, slot: usize, ticket: u64) {
        self.entry(slot).stage = Stage::Ready(ticket);
        self.ready.insert(ticket, slot);
    }

    fn retire(&mut self, slot: usize) -> Entry {
        let entry = self.slots[slot].take().expect("occupied slot");
        if let Stage::Ready(ticket) = entry.stage {
            self.ready.remove(&ticket);
        }
        self.free.push(slot);
        entry
    }
}

impl Core {
    pub(super) fn new(capacity: usize) -> Self {
        Self(Mutex::new(Table {
            slots: (0..capacity).map(|_| None).collect(),
            free: (0..capacity).rev().collect(),
            ready: BTreeMap::new(),
            generation: 0,
            order: 0,
        }))
    }

    fn table(&self) -> MutexGuard<'_, Table> {
        self.0.lock().expect("scheduler state")
    }

    pub(super) fn stats(&self) -> Stats {
        let t = self.table();
        Stats {
            active: t.slots.len() - t.free.len(),
            ready: t.ready.len(),
        }
    }

    pub(super) fn spawn(self: &Arc<Self>, job: Job) -> Option<Task> {
        let mut t = self.table();
        let Some(slot) = t.free.pop() else {
            drop(t);
            return None;
        };
        t.generation += 1;
        let task = Task(Arc::new(Signal {
            owner: Arc::downgrade(self),
            id: Id {
                slot,
                generation: t.generation,
            },
        }));
        t.slots[slot] = Some(Entry {
            task: task.clone(),
            stage: Stage::Idle,
            job: Some(job),
        });
        let ticket = t.stamp();
        t.publish(slot, ticket);
        Some(task)
    }

    pub(super) fn phase(&self, id: Id) -> Option<Phase> {
        self.table().lookup(id).map(|entry| match entry.stage {
            Stage::Idle => Phase::Idle,
            Stage::Ready(_) => Phase::Ready,
            Stage::Reserved(_) => Phase::Reserved,
            Stage::Polling(_) => Phase::Polling,
            Stage::Cancelling => Phase::Cancelling,
        })
    }

    pub(super) fn notify(&self, id: Id) {
        let mut t = self.table();
        match t.lookup(id).map(|e| e.stage) {
            Some(Stage::Idle) => {
                let ticket = t.stamp();
                t.publish(id.slot, ticket);
            }
            Some(Stage::Polling(None)) => {
                // Record the first signal now, but grant no second poll yet.
                let ticket = t.stamp();
                t.entry(id.slot).stage = Stage::Polling(Some(ticket));
            }
            _ => {}
        }
    }

    pub(super) fn cancel(&self, id: Id) -> bool {
        let mut t = self.table();
        match t.lookup(id).map(|entry| entry.stage) {
            None | Some(Stage::Cancelling) => return false,
            Some(Stage::Polling(_)) => t.entry(id.slot).stage = Stage::Cancelling,
            _ => {
                let retired = t.retire(id.slot);
                drop(t);
                drop(retired);
            }
        }
        true
    }

    pub(super) fn reserve(&self, limit: usize) -> VecDeque<Claim> {
        let mut t = self.table();
        let mut claims = VecDeque::new();
        while claims.len() < limit {
            let Some((ticket, slot)) = t.ready.pop_first() else {
                break;
            };
            let entry = t.entry(slot);
            entry.stage = Stage::Reserved(ticket);
            claims.push_back(Claim(entry.task.id()));
        }
        claims
    }

    pub(super) fn release(&self, claims: VecDeque<Claim>) {
        let mut t = self.table();
        for Claim(id) in claims {
            if let Some(Stage::Reserved(ticket)) = t.lookup(id).map(|e| e.stage) {
                t.publish(id.slot, ticket);
            }
        }
    }

    pub(super) fn run(&self, Claim(id): Claim) -> Option<Report> {
        let (mut job, task) = {
            let mut t = self.table();
            let entry = t.slots[id.slot].as_mut()?;
            if entry.task.id() != id || !matches!(entry.stage, Stage::Reserved(_)) {
                return None;
            }
            entry.stage = Stage::Polling(None);
            (entry.job.take().expect("reserved job"), entry.task.clone())
        };

        // User code runs outside the lock. After unwinding the job will
        // only be destroyed, never polled again.
        let waker = task.waker();
        let result = catch_unwind(AssertUnwindSafe(|| {
            job.as_mut().poll(&mut Context::from_waker(&waker))
        }));

        // Cancellation cannot recycle the slot while this poll is in flight.
        let mut t = self.table();
        let entry = t.entry(id.slot);
        let terminal = match (entry.stage, result) {
            (_, Err(payload)) => Err(payload),
            (Stage::Cancelling, Ok(_)) => Ok(Outcome::Cancelled),
            (Stage::Polling(_), Ok(Poll::Ready(()))) => Ok(Outcome::Ready),
            (Stage::Polling(wake), Ok(Poll::Pending)) => {
                entry.job = Some(job);
                if let Some(ticket) = wake {
                    t.publish(id.slot, ticket);
                } else {
                    entry.stage = Stage::Idle;
                }
                return Some(Report {
                    id,
                    outcome: Outcome::Pending,
                });
            }
            _ => unreachable!("poll owns its slot until commit"),
        };
        let retired = t.retire(id.slot);
        drop(t);
        drop(retired);
        drop(job);
        let outcome = match terminal {
            Ok(outcome) => outcome,
            Err(payload) => std::panic::resume_unwind(payload),
        };
        Some(Report { id, outcome })
    }
}
