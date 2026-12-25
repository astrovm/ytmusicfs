//! Small helpers shared by every module.

use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use log::error;

/// Locks a mutex. A panic in another thread does not make our plain data unusable.
pub fn lock<T: ?Sized>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Seconds since 1970, as stored in the cache database.
pub fn unix_now() -> f64 {
    unix_seconds(SystemTime::now())
}

pub fn unix_seconds(time: SystemTime) -> f64 {
    time.duration_since(UNIX_EPOCH)
        .unwrap_or(Duration::ZERO)
        .as_secs_f64()
}

/// The inverse of [`unix_seconds`]; a value no clock can hold becomes 1970.
pub fn system_time(seconds: f64) -> SystemTime {
    Duration::try_from_secs_f64(seconds)
        .ok()
        .and_then(|elapsed| UNIX_EPOCH.checked_add(elapsed))
        .unwrap_or(UNIX_EPOCH)
}

/// Whether something is younger than a limit, in any unit.
pub fn is_within<T: PartialOrd>(age: T, limit: T) -> bool {
    age < limit
}

/// Runs a job on its own thread. Returns whether it started; when it did not, the job is
/// dropped.
pub fn spawn(name: &str, job: impl FnOnce() + Send + 'static) -> bool {
    start(std::thread::Builder::new().name(name.to_owned()), job)
}

pub fn start(thread: std::thread::Builder, job: impl FnOnce() + Send + 'static) -> bool {
    let started = thread.spawn(job);
    started
        .inspect_err(|error| error!("Failed to start a thread: {error}"))
        .is_ok()
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn lock_survives_a_panic_in_another_thread() {
        let mutex = Arc::new(Mutex::new(7));
        let held = Arc::clone(&mutex);
        let result = std::thread::spawn(move || {
            let _guard = held.lock().unwrap();
            panic!("poison the lock");
        })
        .join();
        assert!(result.is_err());
        assert_eq!(*lock(&mutex), 7);
    }

    #[test]
    fn a_thread_that_cannot_start_is_reported() {
        let (sender, receiver) = std::sync::mpsc::channel();
        let again = sender.clone();
        assert!(spawn("test", move || sender.send(1).unwrap()));
        // No computer has this much memory.
        let huge = std::thread::Builder::new().stack_size(usize::MAX / 4);
        assert!(!start(huge, move || again.send(2).unwrap()));
        assert_eq!(receiver.iter().collect::<Vec<_>>(), [1]);
    }

    #[test]
    fn a_limit_is_not_within_itself() {
        assert!(is_within(1.9, 2.0));
        assert!(!is_within(2.0, 2.0));
        assert!(!is_within(Duration::MAX, Duration::ZERO));
    }

    #[test]
    fn times_convert_both_ways() {
        assert_eq!(unix_seconds(system_time(1_234_567.5)), 1_234_567.5);
        assert_eq!(system_time(-1.0), UNIX_EPOCH);
        assert_eq!(system_time(f64::MAX), UNIX_EPOCH);
        assert_eq!(unix_seconds(UNIX_EPOCH - Duration::from_secs(5)), 0.0);
        assert!(unix_now() > 1_700_000_000.0);
    }
}
