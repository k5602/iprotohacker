//! ``WheelWorks`` is such a Recreational project aiming to reinventing the wheel by making some system design decisions
//! to design a threadpool/worker model that actually work on a real world scenario.
//! it may be extracted to another repo later but for now it will serve as a helper for protohackers challenge

use std::{
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{Arc, Mutex, mpsc},
    thread,
};

type Job = Box<dyn FnOnce() + Send + 'static>;

#[derive(Debug)]
struct Worker {
    id: usize,
    thread: Option<thread::JoinHandle<()>>,
}

impl Worker {
    pub fn new(id: usize, rec: Arc<Mutex<mpsc::Receiver<Job>>>) -> Self {
        let thread = thread::spawn(move || {
            loop {
                let message = rec.lock().unwrap().recv();
                match message {
                    Ok(job) => {
                        if let Err(e) = catch_unwind(AssertUnwindSafe(job)) {
                            eprintln!("Worker {id} panicked: {e:?}");
                        }
                    }
                    Err(_) => break,
                }
            }
        });

        Self {
            id,
            thread: Some(thread),
        }
    }
    pub fn id(&self) -> usize {
        self.id
    }
}

#[derive(Debug)]
pub struct Pool {
    workers: Vec<Worker>,
    sender: Option<mpsc::SyncSender<Job>>,
}

impl Pool {
    #[must_use]
    /// # Panics
    /// Panics if `num` is 0 which means a bad user behavior.
    pub fn new(num: usize, bound: usize) -> Self {
        assert!(num > 0 && bound > 0); //test
        let mut workers = Vec::with_capacity(num);
        let (tx, rx) = mpsc::sync_channel(bound);
        let rx = Arc::new(Mutex::new(rx));
        for i in 0..num {
            workers.push(Worker::new(i, Arc::clone(&rx)));
        }
        Self {
            workers,
            sender: Some(tx),
        }
    }

    /// Execute a function on the thread pool.
    /// # Panics
    /// Panics if the thread pool is not initialized properly.
    pub fn execute<F>(&self, f: F)
    where
        F: FnOnce() + Send + 'static,
    {
        let job = Box::new(f);
        self.sender.as_ref().unwrap().send(job).unwrap();
    }
}

impl Drop for Pool {
    fn drop(&mut self) {
        drop(self.sender.take());
        for worker in &mut self.workers {
            if let Some(thread) = worker.thread.take() {
                let _ = thread.join();
            }
        }
    }
}
