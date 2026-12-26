use std::path::Path;
use std::process::ExitCode;

fn main() -> ExitCode {
    let window = std::env::current_exe().unwrap_or_default();
    let backend = ytmusicfs_gui::backend::Backend::find(&window, Path::new("/.flatpak-info"));
    // For the tests of the packages: ends once the window shows this computer.
    let only_once = std::env::args().any(|argument| argument == "--smoke-test");
    ytmusicfs_gui::window::run(backend, only_once)
}
