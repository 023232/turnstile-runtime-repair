use super::{Id, Job, Outcome, Phase, Report, Signal, Stats, Task};
use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll};

pub(super) struct Core(Mutex<Table>);

pub(super) struct Claim(usize);

struct Entry {
    task: Task,
    phase: Phase,
    ticket: Option<u64>,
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

    fn enqueue(&mut self, slot: usize) {
        self.order += 1;
        let entry = self.slots[slot].as_mut().unwrap();
        entry.phase = Phase::Ready;
        entry.ticket = Some(self.order);
        self.ready.insert(self.order, slot);
    }

    fn retire(&mut self, slot: usize) -> Entry {
        let entry = self.slots[slot].take().unwrap();
        if let Some(ticket) = entry.ticket {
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
        let slot = t.free.pop()?;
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
            phase: Phase::Idle,
            ticket: None,
            job: Some(job),
        });
        t.enqueue(slot);
        Some(task)
    }

    pub(super) fn phase(&self, id: Id) -> Option<Phase> {
        self.table().lookup(id).map(|entry| entry.phase)
    }

    pub(super) fn notify(&self, id: Id) {
        let mut t = self.table();
        if t.lookup(id).is_some_and(|entry| entry.ticket.is_none()) {
            t.enqueue(id.slot);
        }
    }

    pub(super) fn cancel(&self, id: Id) -> bool {
        let mut t = self.table();
        match t.lookup(id).map(|entry| entry.phase) {
            None | Some(Phase::Cancelling) => return false,
            Some(Phase::Polling) => {
                t.slots[id.slot].as_mut().unwrap().phase = Phase::Cancelling;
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
        let mut claims = VecDeque::new();
        while claims.len() < limit {
            let Some((_, slot)) = t.ready.pop_first() else {
                break;
            };
            t.slots[slot].as_mut().unwrap().phase = Phase::Reserved;
            claims.push_back(Claim(slot));
        }
        claims
    }

    pub(super) fn release(&self, claims: VecDeque<Claim>) {
        let mut t = self.table();
        for Claim(slot) in claims {
            if let Some(entry) = &t.slots[slot] {
                if entry.phase == Phase::Reserved {
                    t.enqueue(slot);
                }
            }
        }
    }

    pub(super) fn run(&self, Claim(slot): Claim) -> Option<Report> {
        let (mut job, task) = {
            let mut t = self.table();
            let entry = t.slots[slot].as_mut()?;
            if entry.phase != Phase::Reserved {
                return None;
            }
            entry.phase = Phase::Polling;
            (entry.job.take().unwrap(), entry.task.clone())
        };

        let waker = task.waker();
        let mut cx = Context::from_waker(&waker);
        let result = job.as_mut().poll(&mut cx);

        let mut t = self.table();
        let entry = t.slots[slot].as_mut().unwrap();
        let outcome = match (entry.phase, result) {
            (Phase::Cancelling, _) => Outcome::Cancelled,
            (_, Poll::Ready(())) => Outcome::Ready,
            (_, Poll::Pending) => {
                entry.job = Some(job);
                entry.phase = Phase::Idle;
                entry.ticket = None;
                return Some(Report {
                    id: task.id(),
                    outcome: Outcome::Pending,
                });
            }
        };
        t.retire(slot);
        drop(t);
        drop(job);
        Some(Report {
            id: task.id(),
            outcome,
        })
    }
}
