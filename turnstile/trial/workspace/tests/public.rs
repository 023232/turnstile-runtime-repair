use std::future::{pending, poll_fn, ready};
use std::task::Poll;
use std::thread;
use turnstile::{Outcome, Phase, Runtime, Stats};

#[test]
fn capacity_and_limits() {
    assert!(Runtime::new(0).try_spawn(ready(())).is_none());
    let rt = Runtime::new(2);
    let first = rt.try_spawn(ready(())).unwrap();
    let second = rt.try_spawn(ready(())).unwrap();
    assert!(rt.try_spawn(ready(())).is_none());
    assert_eq!(rt.batch(0).next(), None);
    let mut batch = rt.batch(usize::MAX);
    assert_eq!(
        rt.stats(),
        Stats {
            active: 2,
            ready: 0
        }
    );
    assert_eq!(batch.next().unwrap().id, first.id());
    assert_eq!(first.phase(), None);
    assert_eq!(batch.next().unwrap().id, second.id());
    assert_eq!(batch.next(), None);
}

#[test]
fn idle_wakes_coalesce() {
    let rt = Runtime::new(1);
    let task = rt.try_spawn(pending()).unwrap();
    let w = task.waker();
    assert_eq!(rt.batch(1).next().unwrap().outcome, Outcome::Pending);
    assert_eq!(task.phase(), Some(Phase::Idle));
    w.wake_by_ref();
    w.wake();
    assert_eq!(rt.stats().ready, 1);
    assert_eq!(rt.batch(2).count(), 1);
    assert_eq!(task.phase(), Some(Phase::Idle));
}

#[test]
fn signal_from_a_worker() {
    let rt = Runtime::new(1);
    let mut first = true;
    let task = rt
        .try_spawn(poll_fn(move |cx| {
            if std::mem::take(&mut first) {
                let w = cx.waker().clone();
                thread::spawn(move || w.wake()).join().unwrap();
                Poll::Pending
            } else {
                Poll::Ready(())
            }
        }))
        .unwrap();
    let mut batch = rt.batch(2);
    assert_eq!(batch.next().unwrap().outcome, Outcome::Pending);
    assert_eq!(batch.next(), None);
    assert_eq!(task.phase(), Some(Phase::Ready));
    assert_eq!(rt.batch(1).next().unwrap().outcome, Outcome::Ready);
}

#[test]
fn cancelled_handle_is_inert() {
    let rt = Runtime::new(1);
    let old = rt.try_spawn(pending()).unwrap();
    assert!(old.cancel());
    let new = rt.try_spawn(pending()).unwrap();
    assert_ne!(old.id(), new.id());
    assert_eq!(rt.batch(1).next().unwrap().id, new.id());
    old.waker().wake();
    assert!(!old.cancel());
    assert_eq!(new.phase(), Some(Phase::Idle));
}

#[test]
fn returned_prefix_keeps_its_place() {
    let rt = Runtime::new(3);
    let a = rt.try_spawn(ready(())).unwrap();
    let b = rt.try_spawn(ready(())).unwrap();
    let c = rt.try_spawn(ready(())).unwrap();
    let mut batch = rt.batch(2);
    assert_eq!(batch.next().unwrap().id, a.id());
    assert_eq!(b.phase(), Some(Phase::Reserved));
    drop(batch);
    let rest: Vec<_> = rt.batch(3).map(|r| r.id).collect();
    assert_eq!(rest, [b.id(), c.id()]);
}

#[test]
fn an_old_batch_cannot_spend_a_new_reservation() {
    let rt = Runtime::new(1);
    let old = rt.try_spawn(ready(())).unwrap();
    let mut stale = rt.batch(1);
    assert!(old.cancel());
    let new = rt.try_spawn(ready(())).unwrap();
    let mut fresh = rt.batch(1);
    assert_eq!(stale.next(), None);
    assert_eq!(fresh.next().unwrap().id, new.id());
}
