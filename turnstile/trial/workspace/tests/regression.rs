use std::future::{pending, poll_fn, ready};
use std::panic::{catch_unwind, panic_any, AssertUnwindSafe};
use std::sync::mpsc::{channel, Sender};
use std::task::{Poll, Waker};
use std::thread::{self, JoinHandle};
use turnstile::{Outcome, Phase, Report, Runtime, Stats, Task};

fn counts(active: usize, ready: usize) -> Stats {
    Stats { active, ready }
}

fn report(task: &Task, outcome: Outcome) -> Report {
    Report {
        id: task.id(),
        outcome,
    }
}

fn completed(task: &Task) -> Report {
    report(task, Outcome::Ready)
}

fn spawn_ready(rt: &Runtime) -> Task {
    rt.try_spawn(ready(())).unwrap()
}

fn drain(rt: &Runtime) -> Vec<Report> {
    rt.batch(usize::MAX).collect()
}

// Start with an empty ready queue. A worker holds the first poll open until finish.
// All subsequent polls of the same future complete immediately.
struct OpenPoll {
    task: Task,
    signal: Waker,
    reply: Sender<Poll<()>>,
    worker: JoinHandle<Option<Report>>,
}

impl OpenPoll {
    fn start(rt: &Runtime) -> Self {
        let (entered, started) = channel();
        let (reply, wait) = channel();
        let mut pause = Some((entered, wait));
        let task = rt
            .try_spawn(poll_fn(move |cx| {
                if let Some((entered, wait)) = pause.take() {
                    entered.send(cx.waker().clone()).unwrap();
                    wait.recv().unwrap()
                } else {
                    Poll::Ready(())
                }
            }))
            .unwrap();
        let mut batch = rt.batch(usize::MAX);
        assert_eq!(task.phase(), Some(Phase::Reserved));
        let worker = thread::spawn(move || {
            let first = batch.next();
            assert_eq!(batch.next(), None);
            first
        });
        let signal = started.recv().unwrap();
        Self {
            task,
            signal,
            reply,
            worker,
        }
    }

    fn finish(self, result: Poll<()>) -> Option<Report> {
        self.reply.send(result).unwrap();
        self.worker.join().unwrap()
    }
}

struct OnDrop<F: FnOnce()>(Option<F>);

impl<F: FnOnce()> Drop for OnDrop<F> {
    fn drop(&mut self) {
        if let Some(action) = self.0.take() {
            action();
        }
    }
}

#[test]
fn old_batch_cannot_poll_a_reused_slot() {
    let rt = Runtime::new(1);
    let old = spawn_ready(&rt);
    let mut stale = rt.batch(1);
    assert!(old.cancel());
    let new = spawn_ready(&rt);
    let mut current = rt.batch(1);
    assert_ne!(old.id(), new.id());
    assert_eq!(stale.next(), None);
    assert_eq!(new.phase(), Some(Phase::Reserved));
    assert_eq!(current.next(), Some(completed(&new)));
}

#[test]
fn dropping_old_batch_does_not_return_a_new_claim() {
    let rt = Runtime::new(1);
    let old = spawn_ready(&rt);
    let stale = rt.batch(1);
    assert!(old.cancel());
    let new = spawn_ready(&rt);
    let current = rt.batch(1);
    drop(stale);
    assert_eq!(rt.stats(), counts(1, 0));
    assert_eq!(new.phase(), Some(Phase::Reserved));
    assert_eq!(rt.batch(1).next(), None);
    assert_eq!(current.collect::<Vec<_>>(), [completed(&new)]);
}

#[test]
fn cancelled_holes_are_skipped_in_one_call() {
    let rt = Runtime::new(5);
    let a = spawn_ready(&rt);
    let b = spawn_ready(&rt);
    let c = spawn_ready(&rt);
    let d = spawn_ready(&rt);
    let e = spawn_ready(&rt);
    let mut batch = rt.batch(usize::MAX);
    assert!(a.cancel() && b.cancel() && d.cancel());
    assert!(!a.cancel());
    assert_eq!(a.phase(), None);
    assert_eq!(rt.stats(), counts(2, 0));
    let extra = spawn_ready(&rt);
    assert_eq!(batch.next(), Some(completed(&c)));
    assert_eq!(batch.next(), Some(completed(&e)));
    assert_eq!(batch.next(), None);
    assert_eq!(drain(&rt), [completed(&extra)]);
}

#[test]
fn retired_wakers_and_cloned_handles_are_inert() {
    let rt = Runtime::new(1);
    let (capture, received) = channel();
    let done = rt
        .try_spawn(poll_fn(move |cx| {
            capture.send(cx.waker().clone()).unwrap();
            Poll::Ready(())
        }))
        .unwrap();
    assert_eq!(drain(&rt), [completed(&done)]);
    let cancelled = rt.try_spawn(pending()).unwrap();
    let stale = cancelled.clone();
    let signal = cancelled.waker();
    assert!(cancelled.cancel());
    let new = rt.try_spawn(pending()).unwrap();
    assert_ne!(done.id(), new.id());
    assert_ne!(cancelled.id(), new.id());
    assert_eq!(drain(&rt), [report(&new, Outcome::Pending)]);
    received.try_recv().unwrap().wake();
    signal.wake_by_ref();
    stale.waker().wake();
    assert_eq!(done.phase(), None);
    assert_eq!(stale.phase(), None);
    assert!(!done.cancel() && !stale.cancel());
    assert_eq!(new.phase(), Some(Phase::Idle));
    assert_eq!(rt.stats(), counts(1, 0));
}

#[test]
fn same_capacity_runtimes_do_not_share_signals() {
    let left = Runtime::new(1);
    let right = Runtime::new(1);
    let a = left.try_spawn(pending()).unwrap();
    let b = right.try_spawn(pending()).unwrap();
    assert_eq!(left.batch(1).count(), 1);
    assert_eq!(right.batch(1).count(), 1);
    b.waker().wake();
    assert_eq!(a.phase(), Some(Phase::Idle));
    assert!(a.cancel());
    assert_eq!(b.phase(), Some(Phase::Ready));
    assert_eq!(drain(&right), [report(&b, Outcome::Pending)]);
}

#[test]
fn only_the_batch_keeps_the_runtime_alive() {
    let rt = Runtime::new(2);
    let detached = spawn_ready(&rt);
    let expected = completed(&detached);
    drop(detached);
    let task = rt.try_spawn(pending()).unwrap();
    let waker = task.waker();
    let mut batch = rt.batch(2);
    drop(rt);
    assert_eq!(batch.next(), Some(expected));
    assert_eq!(batch.next(), Some(report(&task, Outcome::Pending)));
    assert_eq!(task.phase(), Some(Phase::Idle));
    waker.wake_by_ref();
    assert_eq!(task.phase(), Some(Phase::Ready));
    drop(batch);
    waker.wake();
    assert_eq!(task.phase(), None);
    assert!(!task.cancel());
}

#[test]
fn returned_batches_merge_across_live_work_in_both_orders() {
    for oldest_first in [true, false] {
        let rt = Runtime::new(6);
        let a = spawn_ready(&rt);
        let b = spawn_ready(&rt);
        let c = spawn_ready(&rt);
        let d = spawn_ready(&rt);
        let e = spawn_ready(&rt);
        let mut first = rt.batch(2);
        let second = rt.batch(2);
        assert_eq!(first.next(), Some(completed(&a)));
        let f = spawn_ready(&rt);
        if oldest_first {
            drop(first);
            drop(second);
        } else {
            drop(second);
            drop(first);
        }
        assert_eq!(rt.stats(), counts(5, 5));
        assert_eq!(
            drain(&rt),
            [
                completed(&b),
                completed(&c),
                completed(&d),
                completed(&e),
                completed(&f)
            ]
        );
    }
}

#[test]
fn an_unreturned_batch_does_not_block_later_work() {
    let rt = Runtime::new(4);
    let a = spawn_ready(&rt);
    let b = spawn_ready(&rt);
    let c = spawn_ready(&rt);
    let first = rt.batch(1);
    let second = rt.batch(1);
    drop(second);
    assert_eq!(rt.batch(1).next(), Some(completed(&b)));
    let d = spawn_ready(&rt);
    assert_eq!(a.phase(), Some(Phase::Reserved));
    drop(first);
    assert_eq!(drain(&rt), [completed(&a), completed(&c), completed(&d)]);
}

#[test]
fn ready_and_reserved_wakes_are_covered_by_the_next_poll() {
    let rt = Runtime::new(2);
    let a = rt.try_spawn(pending()).unwrap();
    let b = rt.try_spawn(pending()).unwrap();
    a.waker().wake_by_ref();
    a.waker().wake();
    let mut batch = rt.batch(1);
    assert_eq!(a.phase(), Some(Phase::Reserved));
    a.waker().wake_by_ref();
    a.waker().wake();
    assert_eq!(rt.stats().ready, 1);
    assert_eq!(batch.next(), Some(report(&a, Outcome::Pending)));
    assert_eq!(batch.next(), None);
    assert_eq!(a.phase(), Some(Phase::Idle));
    assert_eq!(drain(&rt), [report(&b, Outcome::Pending)]);
    assert_eq!(rt.stats(), counts(2, 0));
}

#[test]
fn an_idle_wake_joins_the_tail_only_once() {
    let rt = Runtime::new(3);
    let a = rt.try_spawn(pending()).unwrap();
    assert_eq!(drain(&rt), [report(&a, Outcome::Pending)]);
    let b = spawn_ready(&rt);
    let signal = a.waker();
    signal.wake_by_ref();
    let c = spawn_ready(&rt);
    signal.wake();
    assert_eq!(a.phase(), Some(Phase::Ready));
    assert_eq!(
        drain(&rt),
        [completed(&b), report(&a, Outcome::Pending), completed(&c)]
    );
    assert_eq!(a.phase(), Some(Phase::Idle));
    assert_eq!(rt.batch(1).next(), None);
    assert!(a.cancel());
    assert_eq!(rt.stats().active, 0);
}

#[test]
fn first_polling_wake_defines_order_even_across_threads() {
    let rt = Runtime::new(2);
    let open = OpenPoll::start(&rt);
    let a = open.task.clone();
    open.signal.wake_by_ref();
    let b = spawn_ready(&rt);
    a.waker().wake();
    let during = (a.phase(), rt.stats());
    assert_eq!(
        open.finish(Poll::Pending),
        Some(report(&a, Outcome::Pending))
    );
    assert_eq!(during, (Some(Phase::Polling), counts(2, 1)));
    assert_eq!(a.phase(), Some(Phase::Ready));
    assert_eq!(rt.stats().ready, 2);
    assert_eq!(drain(&rt), [completed(&a), completed(&b)]);
}

#[test]
fn a_woken_poll_is_unavailable_until_commit() {
    let rt = Runtime::new(2);
    let open = OpenPoll::start(&rt);
    let a = open.task.clone();
    open.signal.clone().wake();
    let b = spawn_ready(&rt);
    let reserved = rt.batch(usize::MAX);
    let phases = (a.phase(), b.phase());
    assert_eq!(
        open.finish(Poll::Pending),
        Some(report(&a, Outcome::Pending))
    );
    assert_eq!(phases, (Some(Phase::Polling), Some(Phase::Reserved)));
    assert_eq!(reserved.collect::<Vec<_>>(), [completed(&b)]);
    assert_eq!(drain(&rt), [completed(&a)]);
}

#[test]
fn reversed_commits_preserve_first_wake_order() {
    let rt = Runtime::new(3);
    let first = OpenPoll::start(&rt);
    let second = OpenPoll::start(&rt);
    let a = first.task.clone();
    let b = second.task.clone();
    first.signal.wake_by_ref();
    let c = spawn_ready(&rt);
    second.signal.wake_by_ref();
    first.signal.wake_by_ref();
    let second_result = second.finish(Poll::Pending);
    let middle = rt.stats();
    let first_result = first.finish(Poll::Pending);
    assert_eq!(second_result, Some(report(&b, Outcome::Pending)));
    assert_eq!(first_result, Some(report(&a, Outcome::Pending)));
    assert_eq!(middle, counts(3, 2));
    assert_eq!(drain(&rt), [completed(&a), completed(&c), completed(&b)]);
}

#[test]
fn self_wake_is_consumed_by_exactly_one_later_poll() {
    let rt = Runtime::new(1);
    let mut first = true;
    let task = rt
        .try_spawn(poll_fn(move |cx| {
            if std::mem::take(&mut first) {
                cx.waker().wake_by_ref();
                cx.waker().clone().wake();
            }
            Poll::Pending
        }))
        .unwrap();
    let mut initial = rt.batch(usize::MAX);
    assert_eq!(initial.next(), Some(report(&task, Outcome::Pending)));
    assert_eq!(initial.next(), None);
    assert_eq!(task.phase(), Some(Phase::Ready));
    assert_eq!(drain(&rt), [report(&task, Outcome::Pending)]);
    assert_eq!(task.phase(), Some(Phase::Idle));
    assert_eq!(rt.stats().ready, 0);
}

#[test]
fn a_completed_poll_discards_its_early_wake() {
    let rt = Runtime::new(1);
    let open = OpenPoll::start(&rt);
    let a = open.task.clone();
    let stale = open.signal.clone();
    open.signal.wake_by_ref();
    assert_eq!(open.finish(Poll::Ready(())), Some(completed(&a)));
    assert_eq!(rt.stats(), counts(0, 0));
    let b = spawn_ready(&rt);
    stale.wake();
    assert_eq!(drain(&rt), [completed(&b)]);
}

#[test]
fn cancellation_wins_over_both_poll_results_and_all_wakes() {
    for result in [Poll::Pending, Poll::Ready(())] {
        let rt = Runtime::new(1);
        let open = OpenPoll::start(&rt);
        let task = open.task.clone();
        open.signal.wake_by_ref();
        let accepted = task.clone().cancel();
        open.signal.clone().wake();
        let repeated = task.cancel();
        let during = (task.phase(), rt.stats(), rt.try_spawn(ready(())).is_none());
        let outcome = open.finish(result);
        assert!(accepted && !repeated);
        assert_eq!(during, (Some(Phase::Cancelling), counts(1, 0), true));
        assert_eq!(outcome, Some(report(&task, Outcome::Cancelled)));
        assert_eq!(task.phase(), None);
        assert!(!task.cancel());
        assert_eq!(rt.stats(), counts(0, 0));
        let next = spawn_ready(&rt);
        assert_eq!(drain(&rt), [completed(&next)]);
    }
}

#[test]
fn cancel_before_any_polling_wake_keeps_the_slot_occupied() {
    let rt = Runtime::new(1);
    let open = OpenPoll::start(&rt);
    let task = open.task.clone();
    let accepted = task.cancel();
    task.waker().wake_by_ref();
    let state = (task.phase(), rt.stats());
    let blocked = rt.try_spawn(ready(())).is_none();
    let outcome = open.finish(Poll::Pending);
    assert!(accepted && blocked);
    assert_eq!(state, (Some(Phase::Cancelling), counts(1, 0)));
    assert_eq!(outcome, Some(report(&task, Outcome::Cancelled)));
    assert_eq!(rt.stats(), counts(0, 0));
}

#[test]
fn panic_releases_slot_and_the_same_batch_can_continue() {
    let rt = Runtime::new(2);
    let bad = rt
        .try_spawn(poll_fn(|cx| {
            cx.waker().wake_by_ref();
            panic_any(1234_u64);
        }))
        .unwrap();
    let rest = spawn_ready(&rt);
    let mut batch = rt.batch(2);
    let payload = catch_unwind(AssertUnwindSafe(|| batch.next())).unwrap_err();
    assert_eq!(payload.downcast_ref::<u64>(), Some(&1234));
    assert_eq!(bad.phase(), None);
    assert!(!bad.cancel());
    assert_eq!(rt.stats(), counts(1, 0));
    assert_eq!(rest.phase(), Some(Phase::Reserved));
    let new = spawn_ready(&rt);
    assert_ne!(new.id(), bad.id());
    assert_eq!(batch.next(), Some(completed(&rest)));
    assert_eq!(batch.next(), None);
    assert_eq!(drain(&rt), [completed(&new)]);
}

#[test]
fn unwinding_returns_unconsumed_reservations_in_order() {
    let rt = Runtime::new(4);
    let bad = rt.try_spawn(poll_fn(|_| panic_any("fault"))).unwrap();
    let b = spawn_ready(&rt);
    let c = spawn_ready(&rt);
    let d = spawn_ready(&rt);
    let mut batch = rt.batch(3);
    let caught = catch_unwind(AssertUnwindSafe(move || batch.next()));
    assert!(caught.is_err());
    assert_eq!(bad.phase(), None);
    assert_eq!(rt.stats(), counts(3, 3));
    assert_eq!(drain(&rt), [completed(&b), completed(&c), completed(&d)]);
}

#[test]
fn panic_after_cancellation_still_propagates_its_payload() {
    let rt = Runtime::new(1);
    let (provide, get) = channel::<Task>();
    let task = rt
        .try_spawn(poll_fn(move |cx| {
            let current = get.try_recv().unwrap();
            assert!(current.cancel());
            cx.waker().wake_by_ref();
            assert_eq!(current.phase(), Some(Phase::Cancelling));
            panic_any(vec![7_u8, 9]);
        }))
        .unwrap();
    provide.send(task.clone()).unwrap();
    let payload = catch_unwind(AssertUnwindSafe(|| rt.batch(1).next())).unwrap_err();
    assert_eq!(payload.downcast_ref::<Vec<u8>>(), Some(&vec![7, 9]));
    assert_eq!(task.phase(), None);
    assert_eq!(rt.stats(), counts(0, 0));
    assert!(rt.try_spawn(ready(())).is_some());
}

#[test]
fn rejected_future_is_dropped_before_return() {
    for capacity in [0, 1] {
        let rt = Runtime::new(capacity);
        let resident = rt.try_spawn(pending());
        let (done, dropped) = channel();
        let guard = OnDrop(Some(move || {
            let _ = done.send(());
        }));
        let rejected = rt.try_spawn(poll_fn(move |_| {
            let _ = &guard;
            Poll::Pending
        }));
        assert!(rejected.is_none());
        assert_eq!(dropped.try_recv(), Ok(()));
        assert_eq!(rt.batch(0).next(), None);
        assert_eq!(rt.stats(), counts(capacity, capacity));
        if let Some(task) = resident {
            assert!(task.cancel());
            assert_eq!(rt.batch(1).next(), None);
        }
    }
}

#[test]
fn retirement_precedes_reentrant_drop_on_completion_cancel_and_panic() {
    enum End {
        Complete,
        Cancel,
        Panic,
    }

    for end in [End::Complete, End::Cancel, End::Panic] {
        let rt = Runtime::new(1);
        let inside = rt.clone();
        let (provide, handle) = channel::<Task>();
        let (send, observation) = channel();
        let guard = OnDrop(Some(move || {
            if let Ok(old) = handle.try_recv() {
                let phase = old.phase();
                let stats = inside.stats();
                let replacement = inside.try_spawn(ready(()));
                let _ = send.send((phase, stats, replacement));
            }
        }));
        let result = match end {
            End::Complete => Some(Poll::Ready(())),
            End::Cancel => Some(Poll::Pending),
            End::Panic => None,
        };
        let task = rt
            .try_spawn(poll_fn(move |_| {
                let _ = &guard;
                result.unwrap_or_else(|| panic_any(42_u8))
            }))
            .unwrap();
        provide.send(task.clone()).unwrap();
        match end {
            End::Complete => assert_eq!(rt.batch(1).next(), Some(completed(&task))),
            End::Cancel => assert!(task.cancel()),
            End::Panic => {
                let payload = catch_unwind(AssertUnwindSafe(|| rt.batch(1).next())).unwrap_err();
                assert_eq!(payload.downcast_ref::<u8>(), Some(&42));
            }
        }
        let (phase, stats, replacement) = observation.try_recv().unwrap();
        assert_eq!(phase, None);
        assert_eq!(stats, counts(0, 0));
        let new = replacement.unwrap();
        assert_ne!(new.id(), task.id());
        assert_eq!(drain(&rt), [completed(&new)]);
        assert!(observation.try_recv().is_err());
    }
}

#[test]
fn waking_a_reservation_does_not_move_it_on_return() {
    let rt = Runtime::new(3);
    let a = rt.try_spawn(pending()).unwrap();
    let b = spawn_ready(&rt);
    let batch = rt.batch(1);
    a.waker().wake();
    let c = spawn_ready(&rt);
    a.waker().wake_by_ref();
    assert_eq!(a.phase(), Some(Phase::Reserved));
    drop(batch);
    assert_eq!(rt.stats(), counts(3, 3));
    assert_eq!(
        drain(&rt),
        [report(&a, Outcome::Pending), completed(&b), completed(&c)]
    );
    assert_eq!(a.phase(), Some(Phase::Idle));
}

#[test]
fn a_polling_wake_falls_between_older_and_newer_reservations() {
    let rt = Runtime::new(3);
    let open = OpenPoll::start(&rt);
    let a = open.task.clone();
    let b = spawn_ready(&rt);
    let older = rt.batch(1);
    open.signal.wake_by_ref();
    let c = spawn_ready(&rt);
    let newer = rt.batch(1);
    drop(newer);
    assert_eq!(
        open.finish(Poll::Pending),
        Some(report(&a, Outcome::Pending))
    );
    drop(older);
    assert_eq!(drain(&rt), [completed(&b), completed(&a), completed(&c)]);
}

#[test]
fn cancelling_idle_or_reserved_drops_the_future_immediately() {
    for phase in [Phase::Idle, Phase::Reserved] {
        let rt = Runtime::new(1);
        let (send, receive) = channel();
        let guard = OnDrop(Some(move || {
            let _ = send.send(());
        }));
        let task = rt
            .try_spawn(poll_fn(move |_| {
                let _ = &guard;
                Poll::Pending
            }))
            .unwrap();
        let mut batch = rt.batch(1);
        if phase == Phase::Idle {
            assert_eq!(batch.next(), Some(report(&task, Outcome::Pending)));
        }
        assert_eq!(task.phase(), Some(phase));
        assert!(receive.try_recv().is_err());
        assert!(task.cancel());
        assert_eq!(receive.try_recv(), Ok(()));
        assert_eq!(task.phase(), None);
        assert_eq!(rt.stats(), counts(0, 0));
        task.waker().wake();
        assert_eq!(batch.next(), None);
        assert!(!task.cancel());
        assert!(receive.try_recv().is_err());
    }
}
