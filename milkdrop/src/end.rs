//! The end of the program, which takes the graphics away from every thread at once.

use std::sync::{PoisonError, RwLock, RwLockReadGuard};

use anyhow::{Result, ensure};

static HAS_ENDED: RwLock<bool> = RwLock::new(false);

/// Waits until nobody draws, and lets nobody draw again. A program that ends while another thread
/// draws can crash.
pub fn end() {
    *HAS_ENDED.write().unwrap_or_else(PoisonError::into_inner) = true;
}

/// Keeps the end waiting. Fails after it.
pub fn before_the_end() -> Result<RwLockReadGuard<'static, bool>> {
    let has_ended = HAS_ENDED.read().unwrap_or_else(PoisonError::into_inner);
    ensure!(!*has_ended, "The program ends");
    Ok(has_ended)
}
