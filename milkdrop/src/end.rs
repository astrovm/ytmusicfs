//! The end of the program, which takes the graphics away from every thread at once.

use std::sync::{PoisonError, RwLock, RwLockReadGuard};

use anyhow::{Result, ensure};

static END: End = End(RwLock::new(false));

/// Waits until nobody draws, and lets nobody draw again. A program that ends while another thread
/// draws can crash.
pub fn end() {
    END.begin();
}

/// Keeps the end waiting. Fails after it.
pub fn before_the_end() -> Result<RwLockReadGuard<'static, bool>> {
    END.hold()
}

/// Whether the program ends.
struct End(RwLock<bool>);

impl End {
    fn begin(&self) {
        *self.0.write().unwrap_or_else(PoisonError::into_inner) = true;
    }

    fn hold(&self) -> Result<RwLockReadGuard<'_, bool>> {
        let has_ended = self.0.read().unwrap_or_else(PoisonError::into_inner);
        ensure!(!*has_ended, "The program ends");
        Ok(has_ended)
    }
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn the_end_waits_for_whoever_draws() {
        let end = End(RwLock::new(false));
        std::thread::scope(|scope| {
            let draws = end.hold().unwrap();
            let begins = scope.spawn(|| end.begin());
            std::thread::sleep(Duration::from_millis(100));
            assert!(!begins.is_finished());
            drop(draws);
            begins.join().unwrap();
            assert!(end.hold().is_err());
        });
    }
}
