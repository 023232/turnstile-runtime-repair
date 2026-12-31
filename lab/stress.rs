//! Every pending poll hands its wakeup to a separate thread. Run multiple
//! generations through the same slots and test cancellation via stale handles.
#![forbid(unsafe_code)]

use std::future::poll_fn;
use std::sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
    mpsc, Arc, Barrier,
};
use std::task::{Poll, Waker};
use std::thread;

use turnstile::{Outcome, Runtime, Task};

const SLOTS: usize = 64;
const ROUNDS: usize = 32;
const WORKERS: usize = 4;
const EPOCHS: usize = 6;

#[derive(Default)]
struct Job {
    in_poll: AtomicBool,
    polls: AtomicUsize,
}

fn main() {
    let rt = Runtime::new(SLOTS);
    let mut retired: Vec<Task> = Vec::new();
    let mut polls = 0;
    for _ in 0..EPOCHS {
        let (tx, rx) = mpsc::channel::<Waker>();
        let relay = thread::spawn(move || {
            let mut received = 0;
            for w in rx {
                w.wake_by_ref();
                w.wake();
                received += 1;
            }
            received
        });

        let mut current = Vec::new();
        let jobs: Vec<_> = (0..SLOTS).map(|_| Arc::new(Job::default())).collect();
        for job in &jobs {
            let this = job.clone();
            let sender = tx.clone();
            let future = poll_fn(move |cx| {
                assert!(!this.in_poll.swap(true, SeqCst), "double poll");
                let count = this.polls.fetch_add(1, SeqCst) + 1;
                assert!(count <= ROUNDS);
                let outcome = if count == ROUNDS {
                    Poll::Ready(())
                } else {
                    sender.send(cx.waker().clone()).unwrap();
                    Poll::Pending
                };
                this.in_poll.store(false, SeqCst);
                outcome
            });
            current.push(rt.try_spawn(future).unwrap());
        }
        drop(tx);
        for old in &retired {
            assert!(!old.cancel());
            old.waker().wake();
        }
        assert_eq!(rt.stats().ready, SLOTS);
        let start = Arc::new(Barrier::new(WORKERS));
        let mut dispatchers = Vec::new();
        for i in 0..WORKERS {
            let runtime = rt.clone();
            let start = start.clone();
            dispatchers.push(thread::spawn(move || {
                let mut count = 0;
                let mut done = 0;
                start.wait();
                while runtime.stats().active > 0 {
                    let mut batch = runtime.batch(i + 2);
                    // Drop the unconsumed tail. Other batches can return first.
                    match batch.next() {
                        Some(r) => {
                            assert_ne!(r.outcome, Outcome::Cancelled);
                            count += 1;
                            done += usize::from(r.outcome == Outcome::Ready);
                        }
                        None => thread::yield_now(),
                    }
                }
                (count, done)
            }));
        }
        let mut completed = 0;
        let mut steps = 0;
        for t in dispatchers {
            let (count, done) = t.join().unwrap();
            steps += count;
            completed += done;
        }
        assert_eq!(completed, SLOTS);
        assert_eq!(steps, SLOTS * ROUNDS);
        assert_eq!(relay.join().unwrap(), SLOTS * (ROUNDS - 1));
        assert_eq!((rt.stats().ready, rt.stats().active), (0, 0));
        for job in &jobs {
            assert_eq!(job.polls.load(SeqCst), ROUNDS);
            assert!(!job.in_poll.load(SeqCst));
        }
        assert!(current.iter().all(|t| t.phase().is_none()));
        retired = current;
        polls += steps;
    }
    println!(
        "workers={WORKERS} epochs={EPOCHS} slots={SLOTS} polls={polls} done={} relayed={}",
        SLOTS * EPOCHS,
        SLOTS * EPOCHS * (ROUNDS - 1)
    );
}
