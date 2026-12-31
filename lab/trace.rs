//! Replay the same interleaving twice, once with each implementation.
//! State is captured only while the polling thread is parked, or after join.
#![forbid(unsafe_code)]

use std::future::poll_fn;
use std::sync::mpsc::sync_channel;
use std::task::{Poll, Waker};
use std::thread;
use turnstile::{Id, Outcome, Phase, Report, Runtime, Task};

fn state(task: Option<&Task>) -> &'static str {
    match task.map(Task::phase) {
        None => "-",
        Some(None) => "Done",
        Some(Some(phase)) => match phase {
            Phase::Ready => "Ready",
            Phase::Reserved => "Reserved",
            Phase::Polling => "Polling",
            Phase::Cancelling => "Cancelling",
            Phase::Idle => "Idle",
        },
    }
}

fn show(step: &str, rt: &Runtime, a: &Task, b: Option<&Task>, event: &str) {
    let s = rt.stats();
    println!(
        "step|{}|{}|{}|{}|{}|{}",
        step,
        state(Some(a)),
        state(b),
        s.active,
        s.ready,
        event
    );
}

fn wake_path() {
    let rt = Runtime::new(2);
    let (start, started) = sync_channel::<Waker>(0);
    let (resume, resumed) = sync_channel(0);
    let mut second = false;
    let a = rt
        .try_spawn(poll_fn(move |cx| {
            if std::mem::replace(&mut second, true) {
                return Poll::Ready(());
            }
            start.send(cx.waker().clone()).unwrap();
            resumed.recv().unwrap();
            Poll::Pending
        }))
        .unwrap();
    show("admit", &rt, &a, None, "-");
    let mut batch = rt.batch(1);
    show("claim", &rt, &a, None, "-");
    let worker = thread::spawn(move || batch.next().unwrap());
    let waker = started.recv().unwrap();
    show("enter", &rt, &a, None, "-");
    waker.wake_by_ref();
    show("wake", &rt, &a, None, "-");
    let b = rt.try_spawn(async {}).unwrap();
    show("append", &rt, &a, Some(&b), "-");
    waker.wake();
    show("merge", &rt, &a, Some(&b), "-");
    resume.send(()).unwrap();
    let first = worker.join().unwrap();
    assert_eq!(
        first,
        Report {
            id: a.id(),
            outcome: Outcome::Pending
        }
    );
    show("commit", &rt, &a, Some(&b), "A/Pending");
    let claim = rt.batch(1);
    show("reserve", &rt, &a, Some(&b), "-");
    drop(claim);
    show("rollback", &rt, &a, Some(&b), "-");
    for step in ["dispatch1", "dispatch2"] {
        let event = match rt.batch(1).next() {
            Some(Report {
                id,
                outcome: Outcome::Ready,
            }) if id == a.id() => "A/Ready",
            Some(Report {
                id,
                outcome: Outcome::Ready,
            }) if id == b.id() => "B/Ready",
            None => "-",
            _ => panic!("unexpected dispatch"),
        };
        show(step, &rt, &a, Some(&b), event);
    }
}

// Four outstanding claims may return in any order. The fifth task never left
// the queue. The expected order derives solely from the public API.
fn returned_in_order(order: [usize; 4]) -> bool {
    let rt = Runtime::new(5);
    let ids: Vec<Id> = (0..5)
        .map(|_| rt.try_spawn(async {}).unwrap().id())
        .collect();
    let mut held = [(); 4].map(|_| Some(rt.batch(1)));
    for i in order {
        drop(held[i].take());
    }
    rt.batch(usize::MAX).map(|r| r.id).eq(ids)
}

fn main() {
    wake_path();
    let mut checked = 0;
    let mut passed = 0;
    for i in 0..4 {
        for j in 0..4 {
            for k in 0..4 {
                if i == j || i == k || j == k {
                    continue;
                }
                let m = 6 - i - j - k;
                checked += 1;
                passed += u32::from(returned_in_order([i, j, k, m]));
            }
        }
    }
    println!("permutations|{passed}|{checked}");

    let rt = Runtime::new(1);
    let old = rt.try_spawn(async {}).unwrap();
    let mut stale = rt.batch(1);
    assert!(old.cancel());
    let fresh = rt.try_spawn(async {}).unwrap();
    assert_ne!(old.id(), fresh.id());
    let mut live = rt.batch(1);
    let stale_polled = stale.next().is_some();
    let live_polled = live.next().is_some_and(|r| r.id == fresh.id());
    println!("reused_slot|{stale_polled}|{live_polled}");
}
