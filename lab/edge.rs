use std::future::{pending, poll_fn, ready};
use std::panic::{catch_unwind, panic_any, AssertUnwindSafe};
use std::sync::mpsc::sync_channel;
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::thread;
use turnstile::{Id, Outcome, Phase, Report, Runtime, Stats, Task};

fn drain(rt: &Runtime) -> Vec<Id> {
    rt.batch(usize::MAX).map(|r| r.id).collect()
}

#[test]
fn recycled_first_claim_does_not_hide_the_rest() {
    let rt = Runtime::new(2);
    let a = rt.try_spawn(ready(())).unwrap();
    let b = rt.try_spawn(ready(())).unwrap();
    let mut old = rt.batch(2);
    assert!(a.cancel());
    let c = rt.try_spawn(ready(())).unwrap();
    let mut current = rt.batch(1);
    assert_eq!(old.next().unwrap().id, b.id());
    assert_eq!(old.next(), None);
    assert_eq!(current.next().unwrap().id, c.id());
}

#[test]
fn returned_batches_merge_across_new_arrivals() {
    let rt = Runtime::new(5);
    let a = rt.try_spawn(ready(())).unwrap();
    let b = rt.try_spawn(ready(())).unwrap();
    let c = rt.try_spawn(ready(())).unwrap();
    let d = rt.try_spawn(ready(())).unwrap();
    let mut first = rt.batch(2);
    let other = rt.batch(1);
    assert_eq!(first.next().unwrap().id, a.id());
    let e = rt.try_spawn(ready(())).unwrap();
    drop(other);
    b.waker().wake();
    drop(first);
    assert_eq!(drain(&rt), [b.id(), c.id(), d.id(), e.id()]);
}

#[test]
fn covered_signals_do_not_leak_into_the_next_poll() {
    let rt = Runtime::new(2);
    let a = rt.try_spawn(pending()).unwrap();
    let b = rt.try_spawn(ready(())).unwrap();
    a.waker().wake();
    let mut work = rt.batch(1);
    a.waker().wake();
    a.waker().wake_by_ref();
    assert_eq!(work.next().unwrap().id, a.id());
    assert_eq!(a.phase(), Some(Phase::Idle));
    assert_eq!(drain(&rt), [b.id()]);
}

#[test]
fn wake_from_another_thread_is_not_a_recursive_poll() {
    let rt = Runtime::new(1);
    let worker_rt = rt.clone();
    let mut first = true;
    let a = rt
        .try_spawn(poll_fn(move |cx| {
            if std::mem::take(&mut first) {
                let w = cx.waker().clone();
                let helper = worker_rt.clone();
                thread::spawn(move || {
                    w.wake();
                    assert_eq!(helper.batch(1).next(), None);
                })
                .join()
                .unwrap();
                Poll::Pending
            } else {
                Poll::Ready(())
            }
        }))
        .unwrap();
    assert_eq!(drain(&rt), [a.id()]);
    assert_eq!(a.phase(), Some(Phase::Ready));
    assert_eq!(drain(&rt), [a.id()]);
    assert_eq!(a.phase(), None);
}

#[test]
fn completion_discards_a_self_signal() {
    let rt = Runtime::new(1);
    let task = rt
        .try_spawn(poll_fn(|cx| {
            cx.waker().wake_by_ref();
            Poll::Ready(())
        }))
        .unwrap();
    assert_eq!(rt.batch(1).next().unwrap().outcome, Outcome::Ready);
    assert_eq!(task.phase(), None);
    assert_eq!(
        rt.stats(),
        Stats {
            active: 0,
            ready: 0
        }
    );
}

fn cancellation_during(result: Poll<()>) -> Report {
    let rt = Runtime::new(1);
    let (entered, observe) = sync_channel(0);
    let (resume, wait) = sync_channel(0);
    let task = rt
        .try_spawn(poll_fn(move |cx| {
            cx.waker().wake_by_ref();
            entered.send(()).unwrap();
            wait.recv().unwrap();
            result
        }))
        .unwrap();
    let mut batch = rt.batch(1);
    let worker = thread::spawn(move || batch.next().unwrap());
    observe.recv().unwrap();
    assert_eq!(task.phase(), Some(Phase::Polling));
    assert!(task.cancel());
    assert!(!task.cancel());
    task.waker().wake();
    assert_eq!(task.phase(), Some(Phase::Cancelling));
    assert!(rt.try_spawn(ready(())).is_none());
    assert_eq!(rt.stats().ready, 0);
    resume.send(()).unwrap();
    let report = worker.join().unwrap();
    assert_eq!(report.id, task.id());
    assert_eq!(task.phase(), None);
    assert!(rt.try_spawn(ready(())).is_some());
    report
}

#[test]
fn cancellation_discards_a_pending_retry() {
    assert_eq!(
        cancellation_during(Poll::Pending).outcome,
        Outcome::Cancelled
    );
}

#[test]
fn panic_propagates_and_the_batch_can_continue() {
    let rt = Runtime::new(2);
    let broken = rt
        .try_spawn(poll_fn(|cx| {
            cx.waker().wake_by_ref();
            panic_any(490_u32)
        }))
        .unwrap();
    let other = rt.try_spawn(ready(())).unwrap();
    let mut batch = rt.batch(2);
    let payload = catch_unwind(AssertUnwindSafe(|| batch.next())).unwrap_err();
    assert_eq!(payload.downcast_ref::<u32>(), Some(&490));
    assert_eq!(broken.phase(), None);
    assert_eq!(batch.next().unwrap().id, other.id());
    assert_eq!(rt.stats().active, 0);
}

#[test]
fn panic_is_not_converted_to_cancellation() {
    let rt = Runtime::new(1);
    let handle = Arc::new(Mutex::new(None::<Task>));
    let inside = handle.clone();
    let task = rt
        .try_spawn(poll_fn(move |_| {
            assert!(inside.lock().unwrap().as_ref().unwrap().cancel());
            panic_any(91_u8)
        }))
        .unwrap();
    *handle.lock().unwrap() = Some(task.clone());
    let payload = catch_unwind(AssertUnwindSafe(|| rt.batch(1).next())).unwrap_err();
    assert_eq!(payload.downcast_ref::<u8>(), Some(&91));
    assert_eq!(task.phase(), None);
    assert!(rt.try_spawn(ready(())).is_some());
}

#[test]
fn unwinding_restores_unconsumed_reservations() {
    let rt = Runtime::new(3);
    rt.try_spawn(poll_fn(|_| panic_any(10_u16))).unwrap();
    let a = rt.try_spawn(ready(())).unwrap();
    let b = rt.try_spawn(ready(())).unwrap();
    let result = catch_unwind(AssertUnwindSafe(|| {
        let mut work = rt.batch(2);
        work.next()
    }));
    assert!(result.is_err());
    assert_eq!(drain(&rt), [a.id(), b.id()]);
    assert_eq!(rt.stats().active, 0);
}

struct OnDrop {
    owner: Runtime,
    observed: Arc<Mutex<Vec<Stats>>>,
}

impl Drop for OnDrop {
    fn drop(&mut self) {
        let snapshot = self.owner.stats();
        self.observed.lock().unwrap().push(snapshot);
    }
}

#[test]
fn cancellation_releases_before_reentrant_destruction() {
    let rt = Runtime::new(1);
    let observed = Arc::new(Mutex::new(Vec::new()));
    let probe = OnDrop {
        owner: rt.clone(),
        observed: observed.clone(),
    };
    let task = rt.try_spawn(async move { drop(probe) }).unwrap();
    let work = rt.batch(1);
    assert!(task.cancel());
    drop(work);
    assert_eq!(
        *observed.lock().unwrap(),
        [Stats {
            active: 0,
            ready: 0
        }]
    );
}

#[test]
fn a_full_runtime_drops_the_rejected_job_outside_the_lock() {
    let rt = Runtime::new(1);
    let observed = Arc::new(Mutex::new(Vec::new()));
    let probe = OnDrop {
        owner: rt.clone(),
        observed: observed.clone(),
    };
    rt.try_spawn(pending()).unwrap();
    assert!(rt.try_spawn(async move { drop(probe) }).is_none());
    assert_eq!(
        *observed.lock().unwrap(),
        [Stats {
            active: 1,
            ready: 1
        }]
    );
}

#[test]
fn a_batch_is_a_strong_owner_and_a_handle_is_weak() {
    let rt = Runtime::new(1);
    let task = rt.try_spawn(pending()).unwrap();
    let saved = task.waker();
    let mut work = rt.batch(1);
    drop(rt);
    assert_eq!(work.next().unwrap().id, task.id());
    assert_eq!(task.phase(), Some(Phase::Idle));
    drop(work);
    saved.wake();
    assert_eq!(task.phase(), None);
    assert!(!task.cancel());
}
