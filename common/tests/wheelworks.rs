//! Direct tests for `WheelWorks`. No sockets, so failures point at the pool.

use common::wheelworks::Pool;
use std::{
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
    time::Duration,
};

const TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Clone)]
struct Gate(Arc<(Mutex<bool>, Condvar)>);

impl Gate {
    fn new() -> Self {
        Self(Arc::new((Mutex::new(false), Condvar::new())))
    }

    fn wait(&self) {
        let (lock, cond) = &*self.0;
        let mut open = lock.lock().unwrap();
        while !*open {
            open = cond.wait(open).unwrap();
        }
    }

    fn open(&self) {
        let (lock, cond) = &*self.0;
        *lock.lock().unwrap() = true;
        cond.notify_all();
    }
}

#[test]
fn w_unit_jobs_complete_no_loss() {
    let pool = Pool::new(4, 64);
    let done = Arc::new(AtomicUsize::new(0));
    for _ in 0..10_000 {
        let done = Arc::clone(&done);
        pool.execute(move || {
            done.fetch_add(1, Ordering::SeqCst);
        });
    }
    drop(pool);
    assert_eq!(done.load(Ordering::SeqCst), 10_000);
}

#[test]
fn w_unit_workers_parallel_and_capped() {
    let pool = Pool::new(3, 16);
    let gate = Gate::new();
    let (started_tx, started_rx) = mpsc::channel::<()>();
    let current = Arc::new(AtomicUsize::new(0));
    let max = Arc::new(AtomicUsize::new(0));
    let completed = Arc::new(AtomicUsize::new(0));

    for _ in 0..9 {
        let gate = gate.clone();
        let started_tx = started_tx.clone();
        let current = Arc::clone(&current);
        let max = Arc::clone(&max);
        let completed = Arc::clone(&completed);
        pool.execute(move || {
            now(&current, &max);
            let _ = started_tx.send(());
            gate.wait();
            current.fetch_sub(1, Ordering::SeqCst);
            completed.fetch_add(1, Ordering::SeqCst);
        });
    }
    drop(started_tx);

    let mut started = 0;
    for _ in 0..3 {
        if started_rx.recv_timeout(TIMEOUT).is_ok() {
            started += 1;
        }
    }
    let fourth = started_rx.recv_timeout(Duration::from_millis(250));

    gate.open();
    drop(pool);

    assert_eq!(started, 3, "all workers must start a job in parallel");
    assert!(
        fourth.is_err(),
        "a 4th job started while 3 workers were busy"
    );
    assert_eq!(current.load(Ordering::SeqCst), 0);
    assert_eq!(max.load(Ordering::SeqCst), 3);
    assert_eq!(completed.load(Ordering::SeqCst), 9);
}

fn now(current: &AtomicUsize, max: &AtomicUsize) {
    let n = current.fetch_add(1, Ordering::SeqCst) + 1;
    max.fetch_max(n, Ordering::SeqCst);
}

#[test]
fn w_unit_single_worker_fifo() {
    let pool = Pool::new(1, 64);
    let order = Arc::new(Mutex::new(Vec::new()));
    for i in 0..20 {
        let order = Arc::clone(&order);
        pool.execute(move || order.lock().unwrap().push(i));
    }
    drop(pool);
    let expected: Vec<i32> = (0..20).collect();
    assert_eq!(*order.lock().unwrap(), expected);
}

#[test]
fn w_unit_drop_waits_for_running_job() {
    let pool = Pool::new(1, 4);
    let gate = Gate::new();
    let finished = Arc::new(AtomicUsize::new(0));
    let (started_tx, started_rx) = mpsc::channel::<()>();

    let g = gate.clone();
    let f = Arc::clone(&finished);
    pool.execute(move || {
        let _ = started_tx.send(());
        g.wait();
        f.store(1, Ordering::SeqCst);
    });
    assert!(started_rx.recv_timeout(TIMEOUT).is_ok());

    let (dropped_tx, dropped_rx) = mpsc::channel::<()>();
    std::thread::spawn(move || {
        drop(pool);
        let _ = dropped_tx.send(());
    });
    assert!(
        dropped_rx.recv_timeout(Duration::from_millis(250)).is_err(),
        "pool dropped while a job was still running"
    );

    gate.open();
    assert!(dropped_rx.recv_timeout(TIMEOUT).is_ok());
    assert_eq!(finished.load(Ordering::SeqCst), 1);
}

#[test]
fn w_unit_drop_drains_queued_jobs() {
    // The sender closes on drop, but jobs already queued must still run.
    let pool = Pool::new(1, 16);
    let gate = Gate::new();
    let ran = Arc::new(AtomicUsize::new(0));
    let (started_tx, started_rx) = mpsc::channel::<()>();

    let g = gate.clone();
    let r = Arc::clone(&ran);
    pool.execute(move || {
        let _ = started_tx.send(());
        g.wait();
        r.fetch_add(1, Ordering::SeqCst);
    });
    assert!(started_rx.recv_timeout(TIMEOUT).is_ok());

    for _ in 0..5 {
        let r = Arc::clone(&ran);
        pool.execute(move || {
            r.fetch_add(1, Ordering::SeqCst);
        });
    }

    let (dropped_tx, dropped_rx) = mpsc::channel::<()>();
    std::thread::spawn(move || {
        drop(pool);
        let _ = dropped_tx.send(());
    });
    gate.open();

    assert!(dropped_rx.recv_timeout(TIMEOUT).is_ok());
    assert_eq!(ran.load(Ordering::SeqCst), 6);
}

#[test]
fn w_unit_owned_captures() {
    let pool = Pool::new(2, 4);
    let (tx, rx) = mpsc::channel::<usize>();
    pool.execute(move || {
        let data = [7u8; 100];
        let _ = tx.send(data.len());
    });
    drop(pool);
    assert_eq!(rx.recv_timeout(TIMEOUT).unwrap(), 100);
}

#[test]
#[should_panic(expected = "assertion failed")]
fn w_unit_zero_workers_panics() {
    let _pool = Pool::new(0, 1);
}

#[test]
fn w_unit_panicking_job_keeps_capacity() {
    let pool = Pool::new(2, 4);
    pool.execute(|| panic!("boom"));
    let gate = Gate::new();
    let (tx, rx) = mpsc::channel::<()>();
    for _ in 0..2 {
        let gate = gate.clone();
        let tx = tx.clone();
        pool.execute(move || {
            let _ = tx.send(());
            gate.wait();
        });
    }
    drop(tx);
    let mut started = 0;
    for _ in 0..2 {
        if rx.recv_timeout(Duration::from_secs(2)).is_ok() {
            started += 1;
        }
    }
    gate.open();
    drop(pool);
    assert_eq!(started, 2);
}

#[test]
fn w_unit_bounded_queue_blocks_execute() {
    let pool = Pool::new(2, 4);
    let gate = Gate::new();
    for _ in 0..2 {
        let gate = gate.clone();
        pool.execute(move || gate.wait());
    }
    let queued = Arc::new(AtomicUsize::new(0));
    for _ in 0..4 {
        let queued = Arc::clone(&queued);
        pool.execute(move || {
            queued.fetch_add(1, Ordering::SeqCst);
        });
    }

    let (done_tx, done_rx) = mpsc::channel::<()>();
    let extra = std::thread::scope(|scope| {
        let handle = scope.spawn(|| {
            pool.execute(|| {});
            let _ = done_tx.send(());
        });
        let blocked = done_rx.recv_timeout(Duration::from_millis(250)).is_err();
        gate.open();
        let _ = handle.join();
        blocked
    });
    drop(pool);
    assert!(extra, "execute returned while workers and queue were full");
}
