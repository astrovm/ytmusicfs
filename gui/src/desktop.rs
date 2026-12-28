//! What a Mac does in another way. `desktop_mac.rs` has the same names.

use gpui::{App, Keystroke, Modifiers, SharedString, Window, WindowHandle};

use crate::player::Player;
use crate::player::settings::Settings;

/// Shows a folder in the file manager.
pub const OPEN: &str = "xdg-open";
/// Why there can be no music folder, and what helps.
pub const NO_FOLDER: &str = "FUSE 3 is missing. It makes the music folder possible.";
pub const GET_FOLDER: &str = "Install the package fuse3.";

/// How the menu and a screen reader call [`keep_above`].
pub const ABOVE: [&str; 2] = [
    "Keep above other windows…",
    "Window menu, to keep the player above other windows",
];

/// Whether the player stays above other windows, where that is known.
pub const fn is_above(_: &Settings) -> Option<bool> {
    None
}

/// Keeps the player above other windows, or not anymore. Here only the desktop can do that.
pub fn keep_above(_: &mut Settings, window: &Window) {
    window.show_window_menu(window.mouse_position());
}

/// Keeps the other windows and the dialogs of the player from being behind it.
pub const fn follow() {}

/// Moves the player back when it grew over the edge of the screen. Elsewhere, only the desktop can
/// move a window.
pub const fn stay_on_screen() {}

/// What is held down, with the names of the keys that most keyboards have.
pub const fn held(modifiers: Modifiers) -> Modifiers {
    modifiers
}

/// The key to remember until it goes up. X11 does not tell that a key comes again because someone
/// holds it.
pub const fn held_key(name: String) -> Option<String> {
    Some(name)
}

/// What a key means in a text field, where Ctrl moves by words.
pub fn edit(key: &Keystroke) -> (&str, Modifiers) {
    (&key.key, key.modifiers)
}

/// How a menu shows the keys of an item.
pub const fn keys(keys: &'static str) -> SharedString {
    SharedString::new_static(keys)
}

/// Whether a window is seen from its start.
pub const IS_SHOWN: bool = true;

/// Shows a window that was not seen from its start.
pub const fn show(_: &Window) {}

/// Prepares the desktop for the player: only a Mac has a menu bar to fill, for example.
pub const fn adapt(_: WindowHandle<Player>, _: &mut App) {}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use crate::player::controls::Act;
    use crate::player::tests::{Stage, settings};
    use gpui::TestAppContext;

    /// The test window says that it has no such menu.
    #[gpui::test]
    #[should_panic(expected = "not implemented")]
    fn the_desktop_can_keep_the_player_above_other_windows(cx: &TestAppContext) {
        let mut stage = Stage::new(&settings(""), cx);
        let is_on = stage.read(|player| Act::KeepAbove.is_on(&player.settings));
        assert_eq!(is_on, None);
        stage.perform(Act::KeepAbove);
    }

    /// X11 does not tell that a key comes again.
    #[gpui::test]
    fn a_key_is_held_until_it_goes_up(cx: &TestAppContext) {
        let mut stage = Stage::new(&settings("tone"), cx);
        stage.cx.update(|window, _| window.activate_window());
        stage.perform(Act::Play);
        let mix = "ctrl-shift-m";
        let hold = |stage: &mut Stage| {
            stage.hold(mix, false);
            stage.asked("mix")
        };
        assert_eq!([hold(&mut stage), hold(&mut stage)], [1, 0]);
        stage.let_go(mix);
        assert_eq!([hold(&mut stage), hold(&mut stage)], [1, 0]);
        // Another window got the end of it.
        stage.cx.deactivate_window();
        stage.settle();
        assert_eq!(hold(&mut stage), 1);
        // Another key is another wish.
        stage.hold("down", false);
        assert_eq!(hold(&mut stage), 1);
    }
}
