//! The threads that read and write a client's files for its swarms.
//!
//! There are at most `THREADS` of them, however much is asked for at once: a peer may have
//! hundreds of requests with us, each a read, and a thread for each (which is what the
//! runtime's blocking pool gives) is hundreds of threads waking to do a few microseconds of
//! work apiece, most of the time spent starting them and switching between them. What's
//! asked beyond what the threads are doing waits its turn, in the order it was asked. How much
//! can be waiting is for whoever asks to bound, as the swarms do: blocks to write by
//! `memory.unwritten`, reads by `sharing.queued_requests` a peer.
//!
//! A thread is started when there's work and none idle, and goes when it has had none for
//! `IDLE`.

use std::collections::VecDeque;
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

/// Enough that a few slow reads or writes don't hold up the rest, and that hashing has the
/// cores of most machines. More buys nothing: on 12 cores against loopback peers, 8, 16 and
/// 32 threads downloaded at one rate, about 1 GiB/s, and uploaded at one rate.
const THREADS: usize = 16;
const IDLE: Duration = Duration::from_secs(10);

type Job = Box<dyn FnOnce() + Send>;

#[derive(Clone)]
pub(crate) struct DiskPool(Arc<Inner>);

struct Inner {
    state: Mutex<State>,
    work: Condvar,
    most: usize,
}

#[derive(Default)]
struct State {
    waiting: VecDeque<Job>,
    threads: usize,
    idle: usize,
}

impl Default for DiskPool {
    fn default() -> Self {
        Self::new(THREADS)
    }
}

impl DiskPool {
    pub(crate) fn new(most: usize) -> Self {
        assert!(most > 0, "a pool has a thread");
        DiskPool(Arc::new(Inner {
            state: Mutex::default(),
            work: Condvar::new(),
            most,
        }))
    }

    /// Runs `job` on one of the pool's threads, after what was asked before it.
    pub(crate) fn spawn(&self, job: impl FnOnce() + Send + 'static) {
        let mut state = self.0.state.lock().unwrap();
        state.waiting.push_back(Box::new(job));
        if state.waiting.len() <= state.idle {
            self.0.work.notify_one();
        } else if state.threads < self.0.most {
            state.threads += 1;
            drop(state);
            let inner = self.0.clone();
            let started = std::thread::Builder::new()
                .name("disk".into())
                .spawn(move || inner.work());
            if started.is_err() {
                // the threads there are get to it; with none, the next job asks again
                self.0.state.lock().unwrap().threads -= 1;
            }
        }
    }
}

impl Inner {
    fn work(self: Arc<Self>) {
        /// A thread that goes, by its own choice or a job's panic, is no longer counted.
        struct Counted<'a>(&'a Inner);
        impl Drop for Counted<'_> {
            fn drop(&mut self) {
                self.0.state.lock().unwrap_or_else(|e| e.into_inner()).threads -= 1;
            }
        }
        let _counted = Counted(&self);
        loop {
            let mut state = self.state.lock().unwrap();
            let job = loop {
                if let Some(job) = state.waiting.pop_front() {
                    break job;
                }
                state.idle += 1;
                let (woken, wait) = self.work.wait_timeout(state, IDLE).unwrap();
                state = woken;
                state.idle -= 1;
                if wait.timed_out() && state.waiting.is_empty() {
                    return;
                }
            };
            drop(state);
            job();
        }
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::mpsc;

    /// However many jobs are asked for at once, no more than the pool's threads run them, and
    /// every one of them is run.
    #[test]
    fn no_more_threads_than_the_pool_has_whatever_is_asked() {
        let pool = DiskPool::new(3);
        let (running, most) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        let (done, all) = mpsc::channel();
        for _ in 0..200 {
            let (running, most, done) = (running.clone(), most.clone(), done.clone());
            pool.spawn(move || {
                most.fetch_max(running.fetch_add(1, Ordering::SeqCst) + 1, Ordering::SeqCst);
                std::thread::sleep(Duration::from_micros(200));
                running.fetch_sub(1, Ordering::SeqCst);
                let _ = done.send(());
            });
        }
        drop(done);
        assert_eq!(all.iter().count(), 200);
        assert_eq!(most.load(Ordering::SeqCst), 3);
        assert_eq!(pool.0.state.lock().unwrap().threads, 3);
    }

    /// Jobs are run in the order they were asked for: a piece's check is asked after its
    /// writes, and a peer's blocks in the order it wants them.
    #[test]
    fn jobs_run_in_the_order_asked() {
        let pool = DiskPool::new(1);
        let (ran, order) = mpsc::channel();
        for n in 0..100 {
            let ran = ran.clone();
            pool.spawn(move || ran.send(n).unwrap());
        }
        drop(ran);
        assert!(order.iter().eq(0..100));
    }

    /// A job that panics takes its thread with it and nothing else: the next job has one.
    #[test]
    fn a_panic_costs_one_thread() {
        let pool = DiskPool::new(1);
        pool.spawn(|| panic!("a job that fails"));
        let (ran, done) = mpsc::channel();
        while pool.0.state.lock().unwrap().threads > 0 {
            std::thread::yield_now();
        }
        pool.spawn(move || ran.send(()).unwrap());
        done.recv_timeout(Duration::from_secs(5)).unwrap();
    }
}
