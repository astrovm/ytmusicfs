//! What a Mac does in another way. `desktop_mac.rs` has the same names.

use gpui::{App, Keystroke, Modifiers, SharedString, WindowHandle};

use crate::player::Player;

/// Shows a folder in the file manager.
pub const OPEN: &str = "xdg-open";
/// Why there can be no music folder, and what helps.
pub const NO_FOLDER: &str = "FUSE 3 is missing. It makes the music folder possible.";
pub const GET_FOLDER: &str = "Install the package fuse3.";

/// What is held down, with the names of the keys that most keyboards have.
pub const fn held(modifiers: Modifiers) -> Modifiers {
    modifiers
}

/// What a key means in a text field, where Ctrl moves by words.
pub fn edit(key: &Keystroke) -> (&str, Modifiers) {
    (&key.key, key.modifiers)
}

/// How a menu shows the keys of an item.
pub const fn keys(keys: &'static str) -> SharedString {
    SharedString::new_static(keys)
}

/// Fills the menu bar of the desktop, which only a Mac has.
pub const fn show_menu(_: WindowHandle<Player>, _: &mut App) {}
