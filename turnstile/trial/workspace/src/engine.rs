use super::{Id, Job, Outcome, Phase, Report, Signal, Stats, Task};
use std::collections::{BTreeMap, VecDeque};
use std::panic::{catch_unwind, resume_unwind, AssertUnwindSafe};
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll};

pub(super) struct Core(Mutex<Table>);

// Each reservation belongs to a particular allocation, even after cancellation
// frees its slot. Only the owning batch can consume or return that reservation.
pub(super) struct Claim(Id);

#[derive(Clone, Copy)]
enum State {
    Ready(u64),
    Reserved(u64),
    Polling(Option<u64>),
    Cancelling,
    Idle,
}

impl State {
    fn phase(self) -> Phase {
        match self {
            Self::Ready(_) => Phase::Ready,
            Self::Reserved(_) => Phase::Reserved,
            Self::Polling(_) => Phase::Polling,
            Self::Cancelling => Phase::Cancelling,
            Self::Idle => Phase::Idle,
        }
    }
}

struct Entry {
    task: Task,
    state: State,
    // Only Polling and Cancelling lend the job to run(). Neither can be
    // removed or reserved until that same poll commits.
    job: Option<Job>,
}

// All transitions occur under the table lock. Empty slots are exactly the
// free list. The ready index contains exactly Ready entries, by unique ticket.
// A reservation keeps its original ticket. A poll can hold a new, unpublished
// ticket from its first wake. Neither kind blocks work already in the index.
struct Table {
    slots: Vec<Option<Entry>>,
    free: Vec<usize>,
    ready: BTreeMap<u64, usize>,
    generation: u64,
    order: u64,
}

impl Table {
    fn state(&self, id: Id) -> Option<State> {
        let entry = self.slots.get(id.slot)?.as_ref()?;
        (entry.task.id() == id).then_some(entry.state)
    }

    fn entry_mut(&mut self, slot: usize) -> &mut Entry {
        self.slots[slot].as_mut().unwrap()
    }

    fn ticket(&mut self) -> u64 {
        self.order += 1;
        self.order
    }

    fn publish(&mut self, slot: usize, ticket: u64) {
        self.entry_mut(slot).state = State::Ready(ticket);
        self.ready.insert(ticket, slot);
    }

    // Transfer ownership out of the table so the caller can unlock before drop.
    fn retire(&mut self, slot: usize) -> Entry {
        let entry = self.slots[slot].take().unwrap();
        if let State::Ready(ticket) = entry.state {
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
        self.0.lock().unwrap()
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
            state: State::Idle,
            job: Some(job),
        });
        let ticket = t.ticket();
        t.publish(slot, ticket);
        Some(task)
    }

    pub(super) fn phase(&self, id: Id) -> Option<Phase> {
        self.table().state(id).map(State::phase)
    }

    pub(super) fn notify(&self, id: Id) {
        let mut t = self.table();
        match t.state(id) {
            Some(State::Idle) => {
                let ticket = t.ticket();
                t.publish(id.slot, ticket);
            }
            Some(State::Polling(None)) => {
                let ticket = t.ticket();
                t.entry_mut(id.slot).state = State::Polling(Some(ticket));
            }
            _ => {}
        }
    }

    pub(super) fn cancel(&self, id: Id) -> bool {
        let mut t = self.table();
        match t.state(id) {
            None | Some(State::Cancelling) => return false,
            Some(State::Polling(_)) => {
                t.entry_mut(id.slot).state = State::Cancelling;
            }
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
        let count = limit.min(t.ready.len());
        let mut claims = VecDeque::with_capacity(count);
        for _ in 0..count {
            let (ticket, slot) = t.ready.pop_first().unwrap();
            let entry = t.entry_mut(slot);
            entry.state = State::Reserved(ticket);
            claims.push_back(Claim(entry.task.id()));
        }
        claims
    }

    pub(super) fn release(&self, claims: VecDeque<Claim>) {
        let mut t = self.table();
        for Claim(id) in claims {
            if let Some(State::Reserved(ticket)) = t.state(id) {
                t.publish(id.slot, ticket);
            }
        }
    }

    pub(super) fn run(&self, Claim(id): Claim) -> Option<Report> {
        let (mut job, waker) = {
            let mut t = self.table();
            if !matches!(t.state(id), Some(State::Reserved(_))) {
                return None;
            }
            let entry = t.entry_mut(id.slot);
            entry.state = State::Polling(None);
            (entry.job.take().unwrap(), entry.task.waker())
        };

        // The future is exclusively ours. If it unwinds it is retired, never
        // polled again. Keep it alive until the slot has been released.
        let mut cx = Context::from_waker(&waker);
        let result = catch_unwind(AssertUnwindSafe(|| job.as_mut().poll(&mut cx)));

        let mut t = self.table();
        let entry = t.entry_mut(id.slot);
        let outcome = match (result, entry.state) {
            (Err(payload), _) => Err(payload),
            (Ok(_), State::Cancelling) => Ok(Outcome::Cancelled),
            (Ok(Poll::Ready(())), State::Polling(_)) => Ok(Outcome::Ready),
            (Ok(Poll::Pending), State::Polling(wake)) => {
                entry.job = Some(job);
                match wake {
                    Some(ticket) => t.publish(id.slot, ticket),
                    None => entry.state = State::Idle,
                }
                return Some(Report {
                    id,
                    outcome: Outcome::Pending,
                });
            }
            _ => unreachable!("only cancellation can change a running poll's phase"),
        };
        let retired = t.retire(id.slot);
        drop(t);
        drop(retired);
        drop(job);
        match outcome {
            Ok(outcome) => Some(Report { id, outcome }),
            Err(payload) => resume_unwind(payload),
        }
    }
}
