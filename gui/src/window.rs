//! Opens the window.

use std::process::ExitCode;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use gpui::{
    AppContext as _, AsyncApp, Bounds, GraphicalEnvironment, Pixels, QuitMode, TitlebarOptions,
    WindowBounds, WindowDecorations, WindowOptions, WindowingRequest,
};

use crate::backend::Backend;
use crate::panel::{self, Panel, SMALLEST, USUAL};

/// The name of the desktop file, which gives the window its icon.
pub const APP_ID: &str = "io.github.astrovm.YTMusicFS";
/// For desktops that take the icon from the window.
const ICON: &[u8] = include_bytes!("../assets/icon-64.png");

const FRAME: Duration = Duration::from_millis(16);

static ICON_IMAGE: LazyLock<Option<Arc<image::RgbaImage>>> = LazyLock::new(|| {
    let icon = image::load_from_memory_with_format(ICON, image::ImageFormat::Png);
    icon.ok().map(|icon| Arc::new(icon.into_rgba8()))
});

/// A window in the middle of this screen, which can be a small one.
fn options(screen: Bounds<Pixels>) -> WindowOptions {
    let bounds = Bounds::centered_at(screen.center(), USUAL.min(&screen.size));
    WindowOptions {
        app_id: Some(APP_ID.into()),
        titlebar: Some(TitlebarOptions {
            title: Some("YTMusicFS".into()),
            ..TitlebarOptions::default()
        }),
        window_bounds: Some(WindowBounds::Windowed(bounds)),
        window_min_size: Some(SMALLEST),
        window_decorations: Some(WindowDecorations::Server),
        icon: ICON_IMAGE.clone(),
        ..WindowOptions::default()
    }
}

/// Connects to the display, which can fail, and opens the window.
async fn open(cx: &mut AsyncApp, backend: Backend) -> anyhow::Result<gpui::WindowHandle<Panel>> {
    let display = WindowingRequest::Windowed(GraphicalEnvironment::detect());
    cx.update(|cx| cx.request_windowing(display)).await?;
    let window = cx.update(|cx| {
        panel::setup(cx);
        let options = options(Bounds::maximized(None, cx));
        cx.open_window(options, |window, cx| {
            cx.new(|cx| Panel::new(backend, window, cx))
        })
    });
    window.await
}

/// Shows the window until it is closed, or `only_once` until it works.
pub fn run(backend: Backend, only_once: bool) -> ExitCode {
    let failed = Arc::new(AtomicBool::new(false));
    let result = Arc::clone(&failed);
    gpui_platform::application()
        .with_quit_mode(QuitMode::LastWindowClosed)
        // GPUI panics when there is no display at the start.
        .with_windowing(WindowingRequest::Headless)
        .run(move |cx| {
            cx.spawn(async move |cx| {
                match open(cx, backend).await {
                    Ok(window) if only_once => wait_until_ready(cx, window).await,
                    Ok(_) => return,
                    Err(error) => {
                        eprintln!("YTMusicFS cannot open its window: {error:#}");
                        failed.store(true, Ordering::Relaxed);
                    }
                }
                cx.update(|cx| cx.quit());
            })
            .detach();
        });
    if result.load(Ordering::Relaxed) {
        ExitCode::FAILURE
    } else {
        ExitCode::SUCCESS
    }
}

/// Waits for the first status. The one who started this decides how long that may take.
async fn wait_until_ready(cx: &mut AsyncApp, window: gpui::WindowHandle<Panel>) {
    while matches!(window.read_with(cx, |panel, _| panel.is_ready()), Ok(false)) {
        cx.background_executor().timer(FRAME).await;
    }
    println!("ytmusicfs-gui: ready");
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use super::*;
    use gpui::{Size, point, px, size};
    use std::path::Path;

    #[test]
    fn desktops_know_the_window() {
        let options = options(Bounds::default());
        let id = options.app_id.unwrap();
        let file = format!("../packaging/{id}.desktop");
        assert!(Path::new(env!("CARGO_MANIFEST_DIR")).join(file).exists());
        let title = options.titlebar.and_then(|bar| bar.title);
        assert_eq!(title.as_deref(), Some("YTMusicFS"));
        assert_eq!(options.window_decorations, Some(WindowDecorations::Server));
        assert_eq!(options.icon.unwrap().dimensions(), (64, 64));
        assert_eq!(options.window_min_size, Some(SMALLEST));
    }

    #[test]
    fn the_window_fits_in_the_middle_of_the_screen() {
        let bounds = |width: f32, height: f32| {
            let screen = Bounds::new(point(px(100.), px(0.)), size(px(width), px(height)));
            let bounds = options(screen).window_bounds.unwrap().get_bounds();
            assert_eq!(bounds.center(), screen.center());
            bounds.size
        };
        assert_eq!(bounds(1920., 1080.), USUAL);
        let small = Size {
            height: px(600.),
            ..USUAL
        };
        assert_eq!(bounds(1024., 600.), small);
    }
}
