//! Plays songs from YouTube Music.
//!
//! [`music::Music`] gets songs from the `ytmusicfs` command. [`deck::Deck`] decodes them ahead of
//! time, and [`output::play`] takes from there what the sound server asks for.

pub mod deck;
pub mod decoder;
pub mod equalizer;
pub mod music;
#[cfg_attr(target_os = "macos", path = "output_mac.rs")]
pub mod output;
pub mod spectrum;

/// One sample for each ear, from -1 to 1.
pub type Frame = [f32; 2];

/// Locks a mutex, also after a panic in another thread: what it holds is still usable.
pub fn lock<T: ?Sized>(mutex: &std::sync::Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}
