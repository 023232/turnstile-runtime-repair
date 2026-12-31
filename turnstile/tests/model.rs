// Independent oracle: keep held requests in a single arrival log. A reservation
// only hides its entries. Returning it never involves sorting or slot lookup.
use super::*;
use std::collections::{HashSet, VecDeque};
use turnstile::Report;

#[derive(Clone, Copy)]
enum Step {
    Idle,
    Retry,
    Done,
    SignalDone,
}

use Step::*;

const PROGRAMS: &[&[Step]] = &[
    &[Idle],
    &[Done],
    &[Retry],
    &[Retry, Retry, SignalDone],
    &[Idle, Retry, Idle, Done],
];

struct Record {
    task: Task,
    phase: Option<Phase>,
    program: &'static [Step],
    polls: usize,
    actual_polls: Arc<AtomicUsize>,
    drops: Arc<AtomicUsize>,
}

struct Lane {
    work: Batch,
    expected: VecDeque<usize>,
}

struct World {
    rt: Runtime,
    capacity: usize,
    records: Vec<Record>,
    arrivals: Vec<usize>,
    lanes: [Option<Lane>; 3],
    allocated: HashSet<Id>,
}

impl World {
    fn new(capacity: usize) -> Self {
        Self {
            rt: Runtime::new(capacity),
            capacity,
            records: Vec::new(),
            arrivals: Vec::new(),
            lanes: [None, None, None],
            allocated: HashSet::new(),
        }
    }

    fn spawn(&mut self, kind: usize) {
        let program = PROGRAMS[kind];
        let actual_polls = Arc::new(AtomicUsize::new(0));
        let calls = actual_polls.clone();
        let drops = Arc::new(AtomicUsize::new(0));
        let count = CountDrop(drops.clone());
        let result = self.rt.try_spawn(poll_fn(move |cx| {
            let _keep = &count;
            let index = calls.fetch_add(1, SeqCst);
            let action = program[index % program.len()];
            if matches!(action, Retry | SignalDone) {
                cx.waker().wake_by_ref();
                notify_owned(cx.waker().clone());
            }
            match action {
                Done | SignalDone => Poll::Ready(()),
                _ => Poll::Pending,
            }
        }));
        let active = self.records.iter().filter(|r| r.phase.is_some()).count();
        if active >= self.capacity {
            assert!(result.is_none());
            assert_eq!(drops.load(SeqCst), 1);
            return;
        }
        let task = result.unwrap();
        assert!(self.allocated.insert(task.id()));
        assert!(task.id().slot < self.capacity);
        self.arrivals.push(self.records.len());
        self.records.push(Record {
            task,
            phase: Some(Phase::Ready),
            program,
            polls: 0,
            actual_polls,
            drops,
        });
    }

    fn signal(&mut self, index: usize) {
        let record = &mut self.records[index];
        record.task.waker().wake_by_ref();
        record.task.waker().wake();
        if record.phase == Some(Phase::Idle) {
            record.phase = Some(Phase::Ready);
            self.arrivals.push(index);
        }
    }

    fn cancel(&mut self, index: usize) {
        let r = &mut self.records[index];
        assert_eq!(r.task.cancel(), r.phase.take().is_some());
        self.arrivals.retain(|&i| i != index);
    }

    fn release(&mut self, lane: usize) {
        if let Some(previous) = self.lanes[lane].take() {
            drop(previous.work);
            for index in previous.expected {
                if let Some(phase) = &mut self.records[index].phase {
                    assert_eq!(*phase, Phase::Reserved);
                    *phase = Phase::Ready;
                }
            }
        }
    }

    fn reserve(&mut self, lane: usize, limit: usize) {
        self.release(lane);
        let mut expected = VecDeque::new();
        for &index in &self.arrivals {
            if expected.len() == limit {
                break;
            }
            let r = &mut self.records[index];
            if r.phase == Some(Phase::Ready) {
                r.phase = Some(Phase::Reserved);
                expected.push_back(index);
            }
        }
        self.lanes[lane] = Some(Lane {
            work: self.rt.batch(limit),
            expected,
        });
    }

    fn next(&mut self, lane: usize) {
        let Some(lease) = &mut self.lanes[lane] else {
            return;
        };
        let mut wanted = None;
        while let Some(index) = lease.expected.pop_front() {
            let r = &mut self.records[index];
            if r.phase.is_none() {
                continue;
            }
            assert_eq!(r.phase, Some(Phase::Reserved));
            self.arrivals.retain(|&i| i != index);
            let step = r.program[r.polls % r.program.len()];
            r.polls += 1;
            r.phase = match step {
                Idle => Some(Phase::Idle),
                Retry => {
                    self.arrivals.push(index);
                    Some(Phase::Ready)
                }
                Done | SignalDone => None,
            };
            let outcome = if r.phase.is_some() {
                Outcome::Pending
            } else {
                Outcome::Ready
            };
            wanted = Some(Report {
                id: r.task.id(),
                outcome,
            });
            break;
        }
        assert_eq!(lease.work.next(), wanted);
    }

    fn check(&self) {
        let mut slots = HashSet::new();
        let mut ready = 0;
        for r in &self.records {
            assert_eq!(r.task.phase(), r.phase);
            assert_eq!(r.polls, r.actual_polls.load(SeqCst));
            assert_eq!(r.drops.load(SeqCst), usize::from(r.phase.is_none()));
            if let Some(phase) = r.phase {
                assert!(slots.insert(r.task.id().slot));
                ready += usize::from(phase == Phase::Ready);
            }
        }
        assert_eq!(
            self.rt.stats(),
            Stats {
                active: slots.len(),
                ready
            }
        );
    }

    fn finish(&mut self) {
        for lane in 0..3 {
            self.release(lane);
        }
        self.reserve(0, usize::MAX);
        for _ in 0..=self.capacity {
            self.next(0);
        }
        self.check();
    }
}

#[test]
fn all_short_histories() {
    for mut code in 0..7_usize.pow(5) {
        let mut world = World::new(2);
        world.spawn(2);
        world.spawn(0);
        for _ in 0..5 {
            match code % 7 {
                0 => world.reserve(0, 1),
                1 => world.next(0),
                2 => world.release(0),
                3 => world.cancel(0),
                4 => world.spawn(3),
                5 => world.reserve(1, usize::MAX),
                _ => world.signal(1),
            }
            world.check();
            code /= 7;
        }
        world.finish();
    }
}

fn script(capacity: usize, mut seed: u64) {
    // Fixed integer sequence. Machine word size never changes the trace.
    let mut pick = |bound: usize| {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(17);
        ((seed >> 24) % bound as u64) as usize
    };
    let mut world = World::new(capacity);
    for _ in 0..capacity {
        world.spawn(pick(PROGRAMS.len()));
    }
    for _ in 0..640 {
        let lane = pick(3);
        let live: Vec<_> = world
            .records
            .iter()
            .enumerate()
            .filter(|(_, r)| r.phase.is_some())
            .map(|(i, _)| i)
            .collect();
        let index = if live.is_empty() || pick(4) == 0 {
            pick(world.records.len())
        } else {
            live[pick(live.len())]
        };
        match pick(12) {
            0..=2 => world.spawn(pick(PROGRAMS.len())),
            3 => world.cancel(index),
            4 | 5 => world.signal(index),
            6 | 7 => world.reserve(lane, [0, 1, 2, 4, usize::MAX][pick(5)]),
            8 => world.release(lane),
            _ => world.next(lane),
        }
        world.check();
    }
    world.finish();
}

#[test]
fn seeded_small_capacities() {
    for capacity in [1, 2] {
        for seed in [11, 37, 109, 307] {
            script(capacity, seed);
        }
    }
}

#[test]
fn seeded_many_live_claims() {
    for capacity in [7, 23] {
        for seed in [11, 37, 109, 307] {
            script(capacity, seed);
        }
    }
}
