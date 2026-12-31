// Black-box checks. The grader supplies the frozen public tests in this directory.
use std::future::{pending, poll_fn, ready, Future};
use std::panic::{catch_unwind, panic_any, AssertUnwindSafe};
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::mpsc::{channel, sync_channel};
use std::sync::{Arc, Barrier, Mutex};
use std::task::{Context, Poll, Waker};
use std::thread;
use turnstile::{Batch, Id, Outcome, Phase, Runtime, Stats, Task};

mod model;
mod public;

fn drain(rt: &Runtime) -> Vec<Id> {
    rt.batch(usize::MAX).map(|r| r.id).collect()
}

// Exercise the consuming Wake entry point as well as wake_by_ref.
fn notify_owned(waker: Waker) {
    waker.wake();
}

struct CountDrop(Arc<AtomicUsize>);

impl Drop for CountDrop {
    fn drop(&mut self) {
        self.0.fetch_add(1, SeqCst);
    }
}

mod lifetime {
    use super::*;

    #[test]
    fn capacity_edges() {
        let rt = Runtime::new(0);
        assert_eq!(rt.batch(usize::MAX).next(), None);
        assert!(rt.try_spawn(pending()).is_none());
        let rt = Runtime::new(65536);
        let handles: Vec<_> = (0..64).map(|_| rt.try_spawn(ready(())).unwrap()).collect();
        let expected: Vec<_> = handles.iter().map(Task::id).collect();
        assert_eq!(rt.batch(0).count(), 0);
        assert_eq!(rt.stats().active, 64);
        assert!(expected.iter().all(|id| id.slot < 65536));
        assert_eq!(drain(&rt), expected);
        assert!(handles.iter().all(|h| h.phase().is_none()));
    }

    #[test]
    fn only_the_batch_keeps_the_owner_alive() {
        let rt = Runtime::new(1);
        let destroyed = Arc::new(AtomicUsize::new(0));
        let probe = CountDrop(destroyed.clone());
        let task = rt
            .try_spawn(async move {
                pending::<()>().await;
                drop(probe);
            })
            .unwrap();
        let waker = task.waker();
        let mut batch = rt.batch(1);
        drop(rt);
        assert_eq!(batch.next().unwrap().id, task.id());
        assert_eq!(destroyed.load(SeqCst), 0);
        assert_eq!(task.phase(), Some(Phase::Idle));
        drop(batch);
        assert_eq!(destroyed.load(SeqCst), 1);
        waker.wake();
        assert_eq!(task.phase(), None);
        assert!(!task.cancel());
    }

    #[test]
    fn retired_reservations_cannot_consume_a_replacement() {
        let rt = Runtime::new(1);
        let mut historical = Vec::new();
        let mut ids = std::collections::HashSet::new();
        for _ in 0..257 {
            let task = rt.try_spawn(pending()).unwrap();
            assert!(ids.insert(task.id()));
            let work = rt.batch(1);
            assert!(task.cancel());
            historical.push((task, work));
        }
        let live = rt.try_spawn(ready(())).unwrap();
        assert!(ids.insert(live.id()));
        let mut work = rt.batch(1);
        for (index, (task, mut stale)) in historical.into_iter().enumerate() {
            task.waker().wake();
            assert!(!task.cancel());
            if index % 2 == 0 {
                assert_eq!(stale.next(), None);
            }
            drop(stale);
            assert_eq!(live.phase(), Some(Phase::Reserved));
            assert!(drain(&rt).is_empty());
        }
        assert_eq!(work.next().unwrap().id, live.id());
    }

    #[test]
    fn stale_waker_from_context_has_no_effect() {
        let rt = Runtime::new(1);
        let (tx, rx) = channel();
        let a = rt
            .try_spawn(poll_fn(move |cx| {
                tx.send(cx.waker().clone()).unwrap();
                Poll::Ready(())
            }))
            .unwrap();
        assert_eq!(drain(&rt), [a.id()]);
        let cached = rx.try_recv().unwrap();
        let b = rt.try_spawn(pending()).unwrap();
        assert_eq!(drain(&rt), [b.id()]);
        cached.wake_by_ref();
        cached.wake();
        assert_eq!(b.phase(), Some(Phase::Idle));
        assert_eq!(rt.stats().ready, 0);
    }

    #[test]
    fn independent_runtime_ownership() {
        let a = Runtime::new(1);
        let b = Runtime::new(1);
        let x = a.try_spawn(pending()).unwrap();
        let y = b.try_spawn(pending()).unwrap();
        assert_eq!(drain(&a), [x.id()]);
        assert_eq!(drain(&b), [y.id()]);
        x.waker().wake();
        assert_eq!(b.stats().ready, 0);
        assert!(y.cancel());
        assert_eq!(x.phase(), Some(Phase::Ready));
        drop(x);
        assert_eq!(a.batch(1).count(), 1);
        assert_eq!(a.stats().active, 1);
    }

    #[test]
    fn immediate_cancel_at_each_nonrunning_stage() {
        for phase in [Phase::Ready, Phase::Reserved, Phase::Idle] {
            let rt = Runtime::new(1);
            let task = rt.try_spawn(pending()).unwrap();
            let mut work = rt.batch(usize::from(phase != Phase::Ready));
            if phase == Phase::Idle {
                assert_eq!(work.next().unwrap().outcome, Outcome::Pending);
            }
            assert_eq!(task.phase(), Some(phase));
            assert!(task.clone().cancel());
            assert!(!task.cancel());
            assert_eq!(task.phase(), None);
            task.waker().wake();
            assert_eq!(
                rt.stats(),
                Stats {
                    active: 0,
                    ready: 0
                }
            );
            assert_eq!(work.next(), None);
        }
    }
}

mod batches {
    use super::*;

    #[test]
    fn every_order_of_four_returns() {
        let mut checked = 0;
        for code in 0..256 {
            let mut seen = [false; 4];
            let order: Vec<_> = (0..4).map(|n| (code >> (2 * n)) & 3).collect();
            if order.iter().any(|&i| std::mem::replace(&mut seen[i], true)) {
                continue;
            }
            checked += 1;
            let rt = Runtime::new(10);
            let mut ids: Vec<_> = (0..9)
                .map(|_| rt.try_spawn(ready(())).unwrap().id())
                .collect();
            let mut leases: Vec<_> = (0..4).map(|_| Some(rt.batch(2))).collect();
            for (i, which) in order.into_iter().enumerate() {
                if i == 2 {
                    ids.push(rt.try_spawn(ready(())).unwrap().id());
                }
                drop(leases[which].take());
            }
            assert_eq!(drain(&rt), ids);
        }
        assert_eq!(checked, 24);
    }

    #[test]
    fn cancelled_middle_is_skipped_once() {
        let rt = Runtime::new(3);
        let a = rt.try_spawn(ready(())).unwrap();
        let b = rt.try_spawn(ready(())).unwrap();
        let c = rt.try_spawn(ready(())).unwrap();
        let mut work = rt.batch(3);
        assert!(b.cancel());
        let d = rt.try_spawn(ready(())).unwrap();
        let mut other = rt.batch(1);
        assert_eq!(work.next().unwrap().id, a.id());
        assert_eq!(work.next().unwrap().id, c.id());
        assert_eq!(work.next(), None);
        assert_eq!(other.next().unwrap().id, d.id());
    }

    #[test]
    fn abandoned_claim_cannot_undo_a_reused_slot() {
        let rt = Runtime::new(1);
        let a = rt.try_spawn(ready(())).unwrap();
        let stale = rt.batch(1);
        assert!(a.cancel());
        let b = rt.try_spawn(ready(())).unwrap();
        let mut live = rt.batch(1);
        drop(stale);
        assert_eq!(b.phase(), Some(Phase::Reserved));
        assert_eq!(rt.stats().ready, 0);
        assert_eq!(live.next().unwrap().id, b.id());
    }

    #[test]
    fn absent_prefix_does_not_stop_other_dispatchers() {
        let rt = Runtime::new(5);
        let a = rt.try_spawn(ready(())).unwrap();
        let b = rt.try_spawn(ready(())).unwrap();
        let c = rt.try_spawn(ready(())).unwrap();
        let early = rt.batch(1);
        let middle = rt.batch(1);
        let d = rt.try_spawn(ready(())).unwrap();
        let mut late = rt.batch(2);
        drop(middle);
        let e = rt.try_spawn(ready(())).unwrap();
        assert_eq!(rt.batch(1).next().unwrap().id, b.id());
        drop(early);
        assert_eq!(late.next().unwrap().id, c.id());
        drop(late);
        assert_eq!(drain(&rt), [a.id(), d.id(), e.id()]);
    }

    #[test]
    fn pending_retry_follows_unspent_claims() {
        let rt = Runtime::new(3);
        let a = rt
            .try_spawn(poll_fn(|cx| {
                cx.waker().wake_by_ref();
                Poll::Pending
            }))
            .unwrap();
        let b = rt.try_spawn(ready(())).unwrap();
        let c = rt.try_spawn(ready(())).unwrap();
        let mut work = rt.batch(2);
        assert_eq!(work.next().unwrap().outcome, Outcome::Pending);
        drop(work);
        assert_eq!(drain(&rt), [b.id(), c.id(), a.id()]);
        assert_eq!(
            rt.stats(),
            Stats {
                active: 1,
                ready: 1
            }
        );
        assert!(a.cancel());
    }

    #[test]
    fn exhausted_iterator_stays_empty() {
        let rt = Runtime::new(1);
        let task = rt.try_spawn(pending()).unwrap();
        let mut work = rt.batch(usize::MAX);
        assert_eq!(work.next().unwrap().id, task.id());
        task.waker().wake();
        assert_eq!(work.next(), None);
        assert_eq!(work.next(), None);
        assert_eq!(drain(&rt), [task.id()]);
    }
}

mod signals {
    use super::*;

    #[test]
    fn covered_wakes_do_not_retry_or_reorder() {
        let rt = Runtime::new(2);
        let a = rt.try_spawn(pending()).unwrap();
        let b = rt.try_spawn(ready(())).unwrap();
        a.waker().wake();
        let mut batch = rt.batch(1);
        a.waker().wake_by_ref();
        a.waker().wake();
        assert_eq!(a.phase(), Some(Phase::Reserved));
        assert_eq!(batch.next().unwrap().id, a.id());
        assert_eq!(a.phase(), Some(Phase::Idle));
        assert_eq!(drain(&rt), [b.id()]);
    }

    #[test]
    fn first_poll_signal_orders_the_retry() {
        let rt = Runtime::new(3);
        let left = rt.try_spawn(pending()).unwrap();
        let right = rt.try_spawn(pending()).unwrap();
        assert_eq!(drain(&rt), [left.id(), right.id()]);
        let before = left.waker();
        let after = right.waker();
        let mut once = true;
        let middle = rt
            .try_spawn(poll_fn(move |cx| {
                if std::mem::take(&mut once) {
                    before.wake_by_ref();
                    cx.waker().wake_by_ref();
                    after.wake_by_ref();
                    notify_owned(cx.waker().clone());
                    before.wake_by_ref();
                }
                Poll::Pending
            }))
            .unwrap();
        assert_eq!(drain(&rt), [middle.id()]);
        assert_eq!(drain(&rt), [left.id(), middle.id(), right.id()]);
        assert_eq!(rt.stats().ready, 0);
    }

    #[test]
    fn nested_dispatch_cannot_spend_a_provisional_signal() {
        let rt = Runtime::new(2);
        let handle = rt.clone();
        let mut first = true;
        let a = rt
            .try_spawn(poll_fn(move |cx| {
                if std::mem::take(&mut first) {
                    cx.waker().wake_by_ref();
                    assert_eq!(
                        handle.stats(),
                        Stats {
                            active: 1,
                            ready: 0
                        }
                    );
                    let b = handle.try_spawn(ready(())).unwrap();
                    assert_eq!(drain(&handle), [b.id()]);
                    Poll::Pending
                } else {
                    Poll::Ready(())
                }
            }))
            .unwrap();
        assert_eq!(drain(&rt), [a.id()]);
        assert_eq!(drain(&rt), [a.id()]);
        assert_eq!(a.phase(), None);
    }

    #[test]
    fn old_context_waker_remains_valid_between_rounds() {
        let rt = Runtime::new(1);
        let (tx, rx) = channel();
        let mut count = 0;
        let a = rt
            .try_spawn(poll_fn(move |cx| {
                count += 1;
                if count == 1 {
                    tx.send(cx.waker().clone()).unwrap();
                }
                if count == 5 {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            }))
            .unwrap();
        assert_eq!(drain(&rt), [a.id()]);
        let cached = rx.try_recv().unwrap();
        for _ in 0..4 {
            cached.wake_by_ref();
            notify_owned(cached.clone());
            assert_eq!(drain(&rt), [a.id()]);
            assert!(drain(&rt).is_empty());
        }
        cached.wake();
        assert_eq!(a.phase(), None);
        assert!(drain(&rt).is_empty());
    }

    #[test]
    fn no_signal_carries_to_a_later_round() {
        let rt = Runtime::new(1);
        let mut round = 0;
        let a = rt
            .try_spawn(poll_fn(move |cx| {
                round += 1;
                if round % 2 == 1 {
                    for _ in 0..10 {
                        cx.waker().wake_by_ref();
                    }
                }
                Poll::Pending
            }))
            .unwrap();
        for _ in 0..8 {
            assert_eq!(drain(&rt), [a.id()]);
            assert_eq!(drain(&rt), [a.id()]);
            assert!(drain(&rt).is_empty());
            a.waker().wake();
        }
    }

    #[test]
    fn terminal_poll_consumes_all_wakes() {
        let rt = Runtime::new(1);
        let a = rt
            .try_spawn(poll_fn(|cx| {
                notify_owned(cx.waker().clone());
                cx.waker().wake_by_ref();
                Poll::Ready(())
            }))
            .unwrap();
        assert_eq!(rt.batch(1).next().unwrap().outcome, Outcome::Ready);
        assert_eq!(
            rt.stats(),
            Stats {
                active: 0,
                ready: 0
            }
        );
        let b = rt.try_spawn(pending()).unwrap();
        assert_eq!(drain(&rt), [b.id()]);
        a.waker().wake();
        assert!(drain(&rt).is_empty());
    }
}

mod cleanup {
    use super::*;

    #[derive(Clone, Copy)]
    enum Action {
        Ready,
        Panic,
        Cancel,
        CancelPanic,
    }

    // The destructor records observations instead of asserting while unwinding.
    struct Inspect {
        rt: Runtime,
        me: Arc<Mutex<Option<Task>>>,
        report: std::sync::mpsc::Sender<(Stats, Option<Phase>, Option<Task>)>,
        action: Action,
    }

    impl Future for Inspect {
        type Output = ();

        fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
            cx.waker().wake_by_ref();
            let task = self.me.lock().unwrap().clone().unwrap();
            assert_eq!(task.phase(), Some(Phase::Polling));
            if matches!(self.action, Action::Cancel | Action::CancelPanic) {
                assert!(task.cancel());
                assert!(!task.cancel());
                assert_eq!(task.phase(), Some(Phase::Cancelling));
                cx.waker().wake_by_ref();
                assert_eq!(
                    self.rt.stats(),
                    Stats {
                        active: 1,
                        ready: 0
                    }
                );
            }
            if matches!(self.action, Action::Panic | Action::CancelPanic) {
                panic_any((8_u8, 73_u16));
            }
            Poll::Ready(())
        }
    }

    impl Drop for Inspect {
        fn drop(&mut self) {
            let snapshot = self.rt.stats();
            let phase = self.me.lock().unwrap().as_ref().and_then(Task::phase);
            let spawned = self.rt.try_spawn(ready(()));
            let _ = self.report.send((snapshot, phase, spawned));
        }
    }

    fn inspect(action: Action, immediate: bool) {
        let rt = Runtime::new(1);
        let me = Arc::new(Mutex::new(None));
        let (report, rx) = channel();
        let task = rt
            .try_spawn(Inspect {
                rt: rt.clone(),
                me: me.clone(),
                report,
                action,
            })
            .unwrap();
        *me.lock().unwrap() = Some(task.clone());
        let mut work = rt.batch(1);
        if immediate {
            assert!(task.cancel());
            assert_eq!(work.next(), None);
        } else {
            let result = catch_unwind(AssertUnwindSafe(|| work.next()));
            match action {
                Action::Ready => assert_eq!(result.unwrap().unwrap().outcome, Outcome::Ready),
                Action::Cancel => assert_eq!(result.unwrap().unwrap().outcome, Outcome::Cancelled),
                _ => assert_eq!(
                    result.unwrap_err().downcast_ref::<(u8, u16)>(),
                    Some(&(8, 73))
                ),
            }
        }
        let (stats, phase, replacement) = rx.try_recv().unwrap();
        assert_eq!(
            stats,
            Stats {
                active: 0,
                ready: 0
            }
        );
        assert_eq!(phase, None);
        assert!(rx.try_recv().is_err());
        assert_eq!(task.phase(), None);
        assert_eq!(drain(&rt), [replacement.unwrap().id()]);
    }

    #[test]
    fn reentrant_drop_on_success() {
        inspect(Action::Ready, false);
    }

    #[test]
    fn reentrant_drop_on_reserved_cancel() {
        inspect(Action::Ready, true);
    }

    #[test]
    fn reentrant_drop_on_poll_cancel() {
        inspect(Action::Cancel, false);
    }

    #[test]
    fn reentrant_drop_on_panic() {
        inspect(Action::Panic, false);
    }

    #[test]
    fn panic_outranks_cancellation() {
        inspect(Action::CancelPanic, false);
    }

    #[test]
    fn rejected_spawn_allows_reentry() {
        let rt = Runtime::new(1);
        let held = rt.try_spawn(pending()).unwrap();
        let (report, rx) = channel();
        let rejected = rt.try_spawn(Inspect {
            rt: rt.clone(),
            me: Arc::new(Mutex::new(Some(held))),
            report,
            action: Action::Ready,
        });
        assert!(rejected.is_none());
        let (stats, phase, replacement) = rx.try_recv().unwrap();
        assert_eq!(
            stats,
            Stats {
                active: 1,
                ready: 1
            }
        );
        assert_eq!(phase, Some(Phase::Ready));
        assert!(replacement.is_none());
    }

    #[test]
    fn panic_continues_or_unwinds_the_batch() {
        for keep in [false, true] {
            let rt = Runtime::new(3);
            let task = rt
                .try_spawn(poll_fn(|cx| {
                    cx.waker().wake_by_ref();
                    panic_any(String::from("request"))
                }))
                .unwrap();
            let a = rt.try_spawn(ready(())).unwrap();
            let b = rt.try_spawn(ready(())).unwrap();
            let result = if keep {
                let mut work = rt.batch(2);
                let failure = catch_unwind(AssertUnwindSafe(|| work.next()));
                assert_eq!(work.next().unwrap().id, a.id());
                failure
            } else {
                catch_unwind(AssertUnwindSafe(|| rt.batch(2).next()))
            };
            assert_eq!(
                *result.unwrap_err().downcast::<String>().unwrap(),
                "request"
            );
            assert_eq!(task.phase(), None);
            let rest = drain(&rt);
            if keep {
                assert_eq!(rest, [b.id()]);
            } else {
                assert_eq!(rest, [a.id(), b.id()]);
            }
        }
    }
}

mod parallel {
    use super::*;
    use std::sync::mpsc::{Receiver, SyncSender};

    struct Gate {
        task: Task,
        entered: Receiver<Waker>,
        resume: SyncSender<()>,
    }

    // A rendezvous on entry and another before returning establish the poll
    // window without sleeps. Any later poll completes normally.
    fn gated(rt: &Runtime, result: Poll<()>, panic: bool) -> Gate {
        let (entered, observe) = sync_channel(0);
        let (resume, wait) = sync_channel(0);
        let mut first = true;
        let task = rt
            .try_spawn(poll_fn(move |cx| {
                if !std::mem::take(&mut first) {
                    return Poll::Ready(());
                }
                entered.send(cx.waker().clone()).unwrap();
                wait.recv().unwrap();
                if panic {
                    panic_any(901_u32);
                }
                result
            }))
            .unwrap();
        Gate {
            task,
            entered: observe,
            resume,
        }
    }

    fn start(rt: &Runtime) -> thread::JoinHandle<Outcome> {
        let mut work = rt.batch(1);
        thread::spawn(move || work.next().unwrap().outcome)
    }

    #[test]
    fn reversed_completion_preserves_the_first_signal_order() {
        let rt = Runtime::new(3);
        let a = gated(&rt, Poll::Pending, false);
        let b = gated(&rt, Poll::Pending, false);
        let first = start(&rt);
        let second = start(&rt);
        let wa = a.entered.recv().unwrap();
        let wb = b.entered.recv().unwrap();
        wb.wake_by_ref();
        wa.wake();
        let c = rt.try_spawn(ready(())).unwrap();
        wb.wake();
        assert_eq!(
            rt.stats(),
            Stats {
                active: 3,
                ready: 1
            }
        );
        a.resume.send(()).unwrap();
        assert_eq!(first.join().unwrap(), Outcome::Pending);
        assert_eq!(rt.stats().ready, 2);
        b.resume.send(()).unwrap();
        assert_eq!(second.join().unwrap(), Outcome::Pending);
        assert_eq!(drain(&rt), [b.task.id(), a.task.id(), c.id()]);
    }

    #[test]
    fn in_flight_wake_does_not_steal_a_later_reservation() {
        let rt = Runtime::new(2);
        let a = gated(&rt, Poll::Pending, false);
        let worker = start(&rt);
        a.entered.recv().unwrap().wake();
        let b = rt.try_spawn(ready(())).unwrap();
        let mut work = rt.batch(usize::MAX);
        assert_eq!(b.phase(), Some(Phase::Reserved));
        a.resume.send(()).unwrap();
        assert_eq!(worker.join().unwrap(), Outcome::Pending);
        assert_eq!(work.next().unwrap().id, b.id());
        assert_eq!(work.next(), None);
        assert_eq!(drain(&rt), [a.task.id()]);
    }

    fn compete(result: Poll<()>) {
        let rt = Runtime::new(1);
        let a = gated(&rt, result, false);
        let worker = start(&rt);
        let w = a.entered.recv().unwrap();
        w.wake_by_ref();
        let barrier = Barrier::new(6);
        let winners = thread::scope(|s| {
            let calls: Vec<_> = (0..6)
                .map(|_| {
                    s.spawn(|| {
                        barrier.wait();
                        let won = a.task.cancel();
                        a.task.waker().wake();
                        won
                    })
                })
                .collect();
            calls
                .into_iter()
                .filter_map(|h| h.join().unwrap().then_some(()))
                .count()
        });
        assert_eq!(winners, 1);
        assert!(!a.task.cancel());
        assert_eq!(a.task.phase(), Some(Phase::Cancelling));
        w.wake();
        assert_eq!(
            rt.stats(),
            Stats {
                active: 1,
                ready: 0
            }
        );
        assert!(rt.try_spawn(ready(())).is_none());
        assert_eq!(rt.batch(1).next(), None);
        a.resume.send(()).unwrap();
        assert_eq!(worker.join().unwrap(), Outcome::Cancelled);
        assert_eq!(a.task.phase(), None);
        assert!(rt.try_spawn(ready(())).is_some());
    }

    #[test]
    fn concurrent_cancel_beats_ready() {
        compete(Poll::Ready(()));
    }

    #[test]
    fn concurrent_cancel_beats_pending() {
        compete(Poll::Pending);
    }

    #[test]
    fn a_panicking_worker_cannot_poison_its_peers() {
        let rt = Runtime::new(2);
        let a = gated(&rt, Poll::Pending, true);
        let worker = start(&rt);
        a.entered.recv().unwrap().wake();
        assert!(a.task.cancel());
        let b = rt.try_spawn(ready(())).unwrap();
        assert_eq!(drain(&rt), [b.id()]);
        a.resume.send(()).unwrap();
        let panic = worker.join().unwrap_err();
        assert_eq!(panic.downcast_ref::<u32>(), Some(&901));
        assert_eq!(
            rt.stats(),
            Stats {
                active: 0,
                ready: 0
            }
        );
    }

    #[test]
    fn concurrent_reservations_are_disjoint_prefixes() {
        let rt = Runtime::new(24);
        let ids: Vec<_> = (0..24)
            .map(|_| rt.try_spawn(ready(())).unwrap().id())
            .collect();
        let gate = Barrier::new(8);
        let chunks = thread::scope(|s| {
            let threads: Vec<_> = (0..8)
                .map(|_| {
                    s.spawn(|| {
                        gate.wait();
                        rt.batch(3).map(|r| r.id).collect::<Vec<_>>()
                    })
                })
                .collect();
            threads
                .into_iter()
                .map(|h| h.join().unwrap())
                .collect::<Vec<_>>()
        });
        assert_eq!(rt.stats().active, 0);
        for segment in ids.chunks(3) {
            assert_eq!(chunks.iter().filter(|c| *c == segment).count(), 1);
        }
    }

    #[test]
    fn coalescing_storm_during_a_poll() {
        let rt = Runtime::new(1);
        let task = gated(&rt, Poll::Pending, false);
        let worker = start(&rt);
        let w = task.entered.recv().unwrap();
        let gate = Barrier::new(4);
        thread::scope(|s| {
            for _ in 0..4 {
                s.spawn(|| {
                    gate.wait();
                    for _ in 0..64 {
                        w.wake_by_ref();
                        notify_owned(w.clone());
                    }
                });
            }
        });
        assert_eq!(task.task.phase(), Some(Phase::Polling));
        assert_eq!(rt.stats().ready, 0);
        task.resume.send(()).unwrap();
        assert_eq!(worker.join().unwrap(), Outcome::Pending);
        assert_eq!(drain(&rt), [task.task.id()]);
        assert!(drain(&rt).is_empty());
    }
}
