//! Background work: a few threads per kind of task, and a shutdown everyone notices.

use std::collections::VecDeque;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::thread::Builder;
use std::time::Duration;

use log::error;

use crate::util::{lock, start};

type Job = Box<dyn FnOnce() + Send>;

/// Kinds of tasks, each with its own limit, so slow ones cannot starve the others.
#[derive(Clone, Copy, Debug)]
pub enum Pool {
    /// Finding stream URLs.
    Extraction,
    /// Downloading audio.
    Download,
    /// Looking for replacements of dead tracks.
    Repair,
    /// The loops that live as long as the mount.
    Service,
}

const POOLS: usize = 4;

impl Pool {
    fn limit(self) -> usize {
        match self {
            Self::Extraction | Self::Repair | Self::Service => 4,
            Self::Download => 8,
        }
    }
}

#[derive(Default)]
struct State {
    stopping: bool,
    queues: [VecDeque<Job>; POOLS],
    running: [usize; POOLS],
}

#[derive(Default)]
pub struct Tasks {
    state: Mutex<State>,
    changed: Condvar,
}

impl Tasks {
    /// Runs a job as soon as its pool has room. A job is dropped, unrun, once we are stopping.
    pub fn spawn(self: &Arc<Self>, pool: Pool, job: impl FnOnce() + Send + 'static) {
        self.spawn_on(Builder::new(), pool, job);
    }

    fn spawn_on(
        self: &Arc<Self>,
        thread: Builder,
        pool: Pool,
        job: impl FnOnce() + Send + 'static,
    ) {
        let mut state = lock(&self.state);
        if state.stopping {
            return;
        }
        state.queues[pool as usize].push_back(Box::new(job));
        if state.running[pool as usize] < pool.limit() {
            state.running[pool as usize] += 1;
            drop(state);
            let tasks = Arc::clone(self);
            let name = format!("{pool:?}").to_lowercase();
            let started = start(thread.name(name), move || tasks.work(pool));
            lock(&self.state).running[pool as usize] -= usize::from(!started);
        }
    }

    fn work(&self, pool: Pool) {
        loop {
            let mut state = lock(&self.state);
            let Some(job) = state.queues[pool as usize].pop_front() else {
                state.running[pool as usize] -= 1;
                self.changed.notify_all();
                return;
            };
            drop(state);
            if catch_unwind(AssertUnwindSafe(job)).is_err() {
                error!("A background task failed");
            }
        }
    }

    pub fn stopping(&self) -> bool {
        lock(&self.state).stopping
    }

    /// Waits, and returns false as soon as we are stopping.
    pub fn sleep(&self, time: Duration) -> bool {
        let state = lock(&self.state);
        let (state, _) = self
            .changed
            .wait_timeout_while(state, time, |state| !state.stopping)
            .unwrap_or_else(PoisonError::into_inner);
        !state.stopping
    }

    /// Drops queued jobs and waits for running ones. Returns false if some did not end in time.
    pub fn stop(&self, limit: Duration) -> bool {
        let mut state = lock(&self.state);
        state.stopping = true;
        let dropped = std::mem::take(&mut state.queues);
        self.changed.notify_all();
        drop(state);
        // Outside the lock: dropping a job can wake whoever waits for its result.
        drop(dropped);
        let state = lock(&self.state);
        let busy = |state: &mut State| state.running.iter().any(|&count| count > 0);
        let (mut state, _) = self
            .changed
            .wait_timeout_while(state, limit, busy)
            .unwrap_or_else(PoisonError::into_inner);
        !busy(&mut state)
    }
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use super::*;
    use std::sync::mpsc;
    use std::time::Instant;

    const SHORT: Duration = Duration::from_millis(50);
    const LONG: Duration = Duration::from_secs(20);

    #[test]
    fn a_pool_runs_every_job_within_its_limit() {
        let tasks = Arc::new(Tasks::default());
        let (started, starts) = mpsc::channel();
        let gate = Arc::new((Mutex::new(false), Condvar::new()));
        for number in 0..6 {
            let (started, gate) = (started.clone(), Arc::clone(&gate));
            tasks.spawn(Pool::Extraction, move || {
                started.send(number).unwrap();
                let open = lock(&gate.0);
                drop(gate.1.wait_while(open, |open| !*open).unwrap());
            });
        }
        for _ in 0..4 {
            starts.recv_timeout(LONG).unwrap();
        }
        assert!(starts.recv_timeout(SHORT).is_err());
        // Another pool still has room.
        tasks.spawn(Pool::Download, move || started.send(100).unwrap());
        assert_eq!(starts.recv_timeout(LONG), Ok(100));
        *lock(&gate.0) = true;
        gate.1.notify_all();
        assert_eq!(starts.iter().count(), 2);
        assert!(tasks.stop(LONG));
    }

    #[test]
    fn limits_differ_per_pool() {
        assert_eq!(Pool::Download.limit(), 8);
        for pool in [Pool::Extraction, Pool::Repair, Pool::Service] {
            assert_eq!(pool.limit(), 4);
        }
    }

    #[test]
    fn a_panic_does_not_end_the_pool() {
        let tasks = Arc::new(Tasks::default());
        let (sender, receiver) = mpsc::channel();
        for _ in 0..5 {
            tasks.spawn(Pool::Repair, || panic!("expected in this test"));
        }
        tasks.spawn(Pool::Repair, move || sender.send(()).unwrap());
        receiver.recv_timeout(LONG).unwrap();
        assert!(tasks.stop(LONG));
    }

    #[test]
    fn a_thread_that_cannot_start_leaves_its_room_to_others() {
        let tasks = Arc::new(Tasks::default());
        let (sender, receiver) = mpsc::channel();
        for number in 0..4 {
            let sender = sender.clone();
            // No computer has this much memory.
            let huge = Builder::new().stack_size(usize::MAX / 4);
            tasks.spawn_on(huge, Pool::Repair, move || sender.send(number).unwrap());
        }
        tasks.spawn(Pool::Repair, move || sender.send(4).unwrap());
        for number in 0..5 {
            assert_eq!(receiver.recv_timeout(LONG), Ok(number));
        }
        assert!(tasks.stop(LONG));
    }

    #[test]
    fn stopping_wakes_sleepers_and_drops_queued_jobs() {
        let tasks = Arc::new(Tasks::default());
        assert!(tasks.sleep(Duration::from_millis(1)));
        assert!(!tasks.stopping());
        let (sender, receiver) = mpsc::channel();
        let (started, starts) = mpsc::channel();
        for _ in 0..5 {
            let (sender, sleeper) = (sender.clone(), Arc::clone(&tasks));
            let started = started.clone();
            tasks.spawn(Pool::Service, move || {
                started.send(()).unwrap();
                sender.send(sleeper.sleep(LONG)).unwrap();
            });
        }
        for _ in 0..4 {
            starts.recv_timeout(LONG).unwrap();
        }
        let start = Instant::now();
        assert!(tasks.stop(LONG));
        assert!(start.elapsed() < LONG / 2);
        assert!(tasks.stopping());
        tasks.spawn(Pool::Service, move || sender.send(true).unwrap());
        assert_eq!(receiver.iter().collect::<Vec<_>>(), [false; 4]);
    }

    #[test]
    fn stop_reports_a_job_that_does_not_end() {
        let tasks = Arc::new(Tasks::default());
        let (release, wait) = mpsc::channel::<()>();
        let (started, starts) = mpsc::channel();
        tasks.spawn(Pool::Download, move || {
            started.send(()).unwrap();
            assert!(wait.recv().is_err());
        });
        starts.recv_timeout(LONG).unwrap();
        assert!(!tasks.stop(SHORT));
        drop(release);
        assert!(tasks.stop(LONG));
    }
}
