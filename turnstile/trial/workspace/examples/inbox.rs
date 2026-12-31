// An acknowledgement arrives while the request future is still being polled.
use std::future::poll_fn;
use std::sync::mpsc::sync_channel;
use std::task::{Poll, Waker};
use std::thread;
use turnstile::Runtime;

fn main() {
    let rt = Runtime::new(1);
    let (issue, issued) = sync_channel::<Waker>(0);
    let (ack, acknowledged) = sync_channel(0);
    let worker = thread::spawn(move || {
        let waker = issued.recv().unwrap();
        waker.wake_by_ref();
        waker.wake();
        ack.send(()).unwrap();
    });
    let mut first = true;
    rt.try_spawn(poll_fn(move |cx| {
        if std::mem::take(&mut first) {
            issue.send(cx.waker().clone()).unwrap();
            acknowledged.recv().unwrap();
            Poll::Pending
        } else {
            Poll::Ready(())
        }
    }))
    .unwrap();

    for turn in 1..=2 {
        let outcome = rt.batch(1).next().map(|r| r.outcome);
        let stats = rt.stats();
        println!(
            "{turn} {outcome:?} active={} ready={}",
            stats.active, stats.ready
        );
    }
    worker.join().unwrap();
}
