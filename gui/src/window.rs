//! Opens the windows.

use std::path::PathBuf;
use std::process::ExitCode;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use gpui::{
    App, AppContext as _, AsyncApp, Bounds, Entity, GraphicalEnvironment, Pixels, PlatformDisplay,
    QuitMode, Size, Task, TitlebarOptions, WindowBackgroundAppearance, WindowBounds,
    WindowDecorations, WindowHandle, WindowOptions, WindowingRequest, px,
};

use crate::backend::Backend;
use crate::desktop;
use crate::finder::Finder;
use crate::panel::{self, Panel};
use crate::player::controls::{self, Page};
use crate::player::settings::Settings;
use crate::player::{Places, Player, Services};
use crate::sound::deck::Deck;
use crate::sound::music::Music;
use crate::sound::output;
use crate::visual::film::Film;
use crate::visual::show;
use crate::visual::view::{self, Visual};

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
fn options(title: &str, usual: Size<Pixels>, screen: Bounds<Pixels>) -> WindowOptions {
    let bounds = Bounds::centered_at(screen.center(), usual.min(&screen.size));
    WindowOptions {
        app_id: Some(APP_ID.into()),
        titlebar: Some(TitlebarOptions {
            title: Some(title.to_owned().into()),
            ..TitlebarOptions::default()
        }),
        window_bounds: Some(WindowBounds::Windowed(bounds)),
        window_min_size: Some(panel::SMALLEST),
        window_decorations: Some(WindowDecorations::Server),
        icon: ICON_IMAGE.clone(),
        show: desktop::IS_SHOWN,
        ..WindowOptions::default()
    }
}

/// The player draws everything itself, up to its edges.
fn player_options(settings: &Settings, screen: Bounds<Pixels>) -> WindowOptions {
    let whole = controls::whole(settings);
    let bounds = Bounds::centered_at(screen.center(), whole);
    WindowOptions {
        // Its size already depends on the screen.
        window_bounds: Some(WindowBounds::Windowed(bounds)),
        window_min_size: None,
        window_decorations: Some(WindowDecorations::Client),
        window_background: WindowBackgroundAppearance::Transparent,
        titlebar: Some(TitlebarOptions {
            title: Some("YTMusicFS".into()),
            appears_transparent: true,
            ..TitlebarOptions::default()
        }),
        ..options("YTMusicFS", whole, screen)
    }
}

/// Opens the settings.
pub fn open_panel(
    backend: Backend,
    music: Music,
    player: Entity<Player>,
    cx: &mut App,
) -> Task<anyhow::Result<WindowHandle<Panel>>> {
    let options = options(panel::NAME, panel::USUAL, Bounds::maximized(None, cx));
    cx.open_window(options, |window, cx| {
        desktop::show(window);
        let owner = player.clone();
        let panel = cx.new(|cx| Panel::new(backend, player, window, cx));
        let mut known = None;
        let watch = cx.observe(&panel, move |panel, cx| {
            let new = panel.read(cx).sources();
            if known.is_some() && known != new {
                // The command looks only at its start which browser to use, and it still has what
                // was in the cache.
                let (music, player) = (music.clone(), owner.clone());
                let restart = cx.background_spawn(async move { music.restart() });
                cx.spawn(async move |cx| {
                    restart.await;
                    player.update(cx, Player::look_again)
                })
                .detach();
            }
            known = new;
        });
        watch.detach();
        panel
    })
}

/// The size of the window that finds music. It is small when it only asks for something.
#[must_use]
pub const fn finder_size(page: Page) -> Size<Pixels> {
    let (width, height) = if page.is_question() {
        (480., 160.)
    } else {
        (640., 640.)
    };
    Size {
        width: px(width),
        height: px(height),
    }
}

/// The size of the window with MilkDrop.
const VISUAL: Size<Pixels> = Size {
    width: px(800.),
    height: px(600.),
};

fn finder_options(page: Page, screen: Bounds<Pixels>) -> WindowOptions {
    let size = finder_size(page);
    WindowOptions {
        window_min_size: Some(size.min(&panel::SMALLEST)),
        ..options(crate::finder::NAME, size, screen)
    }
}

/// Opens the window that finds music.
pub fn open_finder(
    page: Page,
    music: Music,
    player: &Entity<Player>,
    cx: &mut App,
) -> Task<anyhow::Result<WindowHandle<Finder>>> {
    let options = finder_options(page, Bounds::maximized(None, cx));
    let player = player.clone();
    cx.open_window(options, move |window, cx| {
        desktop::show(window);
        cx.new(|cx| Finder::new(page, music, player, window, cx))
    })
}

/// Opens the window with MilkDrop, maybe only to fill the screen.
pub fn open_visual(
    player: Entity<Player>,
    main: WindowHandle<Player>,
    film: Entity<Film>,
    is_for_whole: bool,
    cx: &mut App,
) -> Task<anyhow::Result<WindowHandle<Visual>>> {
    let options = options(view::NAME, VISUAL, Bounds::maximized(None, cx));
    cx.open_window(options, move |window, cx| {
        desktop::show(window);
        cx.new(|cx| Visual::new(player, main, film, is_for_whole, window, cx))
    })
}

/// Connects to the display, which can fail, and opens the player.
async fn open(cx: &mut AsyncApp, services: Services) -> anyhow::Result<WindowHandle<Player>> {
    let display = WindowingRequest::Windowed(GraphicalEnvironment::detect());
    cx.update(|cx| cx.request_windowing(display)).await?;
    let window = cx.update(|cx| open_player(services, cx)).await?;
    cx.update(|cx| desktop::adapt(window, cx));
    Ok(window)
}

/// The size of the first screen. Wayland does not say which one that is, so it can also be the
/// last one with the player, or the largest one.
fn known(
    first: Option<Size<Pixels>>,
    last: Option<Size<Pixels>>,
    others: impl Iterator<Item = Size<Pixels>>,
) -> Option<Size<Pixels>> {
    let largest = || others.reduce(|one, other| one.max(&other));
    first.or(last).or_else(largest)
}

/// Opens the player as it was left.
pub fn open_player(services: Services, cx: &mut App) -> Task<anyhow::Result<WindowHandle<Player>>> {
    panel::setup(cx);
    let screen = Bounds::maximized(None, cx);
    let mut settings = Settings::load(&services.places.settings);
    let size = |display: Rc<dyn PlatformDisplay>| display.visible_bounds().size;
    let others = cx.displays().into_iter().map(size);
    settings.screen = known(cx.primary_display().map(size), settings.screen, others);
    let options = player_options(&settings, screen);
    cx.open_window(options, move |window, cx| {
        desktop::show(window);
        let player = cx.new(|cx| Player::new(services, settings, window, cx));
        let closing = player.clone();
        window.on_window_should_close(cx, move |_, cx| {
            closing.update(cx, |player, _| player.save());
            // The other windows are parts of the player.
            cx.quit();
            true
        });
        player
    })
}

/// Shows the player until it is closed, or `only_once` until it works.
pub fn run(backend: Backend, only_once: bool) -> ExitCode {
    let music = Music::new(backend.clone());
    let deck = Deck::new(Arc::new(music.clone()));
    let services = Services {
        backend,
        music,
        deck: Arc::clone(&deck),
        places: Places::new(|name| std::env::var_os(name).map(PathBuf::from)),
        artist: Arc::new(show::start),
    };
    let sound = Arc::clone(&deck);
    let sound = std::thread::spawn(move || output::play(&sound));
    let failed = Arc::new(AtomicBool::new(false));
    let result = Arc::clone(&failed);
    gpui_platform::application()
        .with_quit_mode(QuitMode::LastWindowClosed)
        // GPUI panics when there is no display at the start.
        .with_windowing(WindowingRequest::Headless)
        .run(move |cx| {
            cx.on_app_quit(|_| {
                show::end();
                std::future::ready(())
            })
            .detach();
            cx.spawn(async move |cx| {
                match open(cx, services).await {
                    Ok(window) if only_once => match wait_until_ready(cx, window).await {
                        Ok(()) => println!("ytmusicfs-gui: ready"),
                        Err(error) => println!("ytmusicfs-gui: {error}"),
                    },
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
    deck.close();
    // It only plays, and has nothing to lose when it failed.
    let _failed = sound.join();
    if result.load(Ordering::Relaxed) {
        ExitCode::FAILURE
    } else {
        ExitCode::SUCCESS
    }
}

/// Waits until the command answers, MilkDrop starts and the player is on the screen. The one who
/// started this decides how long that may take.
async fn wait_until_ready(cx: &mut AsyncApp, window: WindowHandle<Player>) -> Result<(), String> {
    let closed = |_| "The player was closed".to_owned();
    let report = window.read_with(cx, |player, cx| player.check(cx));
    report.map_err(closed)?.await?;
    while !window
        .read_with(cx, |player, _| player.is_ready())
        .map_err(closed)?
    {
        cx.background_executor().timer(FRAME).await;
    }
    Ok(())
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use super::*;
    use crate::player::controls::Act;
    use crate::player::tests::{Stage, settings};
    use futures::FutureExt;
    use gpui::{Context, Point, Size, TestAppContext, VisualContext, point, px, size};
    use serde_json::json;
    use std::path::Path;

    #[test]
    fn desktops_know_the_window() {
        let options = options("YTMusicFS", panel::USUAL, Bounds::default());
        let id = options.app_id.unwrap();
        let file = format!("../packaging/{id}.desktop");
        assert!(Path::new(env!("CARGO_MANIFEST_DIR")).join(file).exists());
        let title = options.titlebar.and_then(|bar| bar.title);
        assert_eq!(title.as_deref(), Some("YTMusicFS"));
        assert_eq!(options.window_decorations, Some(WindowDecorations::Server));
        assert_eq!(options.icon.unwrap().dimensions(), (64, 64));
        assert_eq!(options.window_min_size, Some(panel::SMALLEST));
    }

    #[test]
    fn a_window_with_one_question_is_small() {
        let screen = Bounds::new(Point::default(), size(px(1920.), px(1080.)));
        for (page, usual, smallest) in [
            (Page::Search, (640., 640.), (360., 400.)),
            (Page::Time, (480., 160.), (360., 160.)),
            (Page::Preset, (480., 160.), (360., 160.)),
        ] {
            let options = finder_options(page, screen);
            let size_of = |(width, height)| size(px(width), px(height));
            let bounds = options.window_bounds.unwrap().get_bounds();
            assert_eq!(bounds.size, size_of(usual));
            assert_eq!(options.window_min_size, Some(size_of(smallest)));
        }
    }

    #[test]
    fn the_largest_screen_counts_when_none_is_the_first() {
        let one = |width: f32, height: f32| size(px(width), px(height));
        let others = || [one(1., 4.), one(3., 2.)].into_iter();
        let (first, last) = (Some(one(1., 1.)), Some(one(2., 2.)));
        assert_eq!(known(first, last, others()), first);
        assert_eq!(known(None, last, others()), last);
        assert_eq!(known(None, None, others()), Some(one(3., 4.)));
        assert_eq!(known(None, None, std::iter::empty()), None);
    }

    #[gpui::test]
    fn the_player_is_never_larger_than_the_screen(cx: &TestAppContext) {
        for (chosen, fitting) in [(None, 200), (Some(400), 250), (Some(100), 100)] {
            let before = Settings {
                size: chosen,
                ..Settings::default()
            };
            let stage = Stage::new(&before, cx);
            let now = stage.read(|player| (player.settings.size, player.settings.size()));
            // A larger screen can come later.
            assert_eq!(now, (chosen, fitting));
        }
    }

    #[test]
    fn the_player_has_no_frame() {
        // Wayland does not always say how large the screen is.
        let screen = Bounds::new(Point::default(), size(px(1024.), px(400.)));
        let options = player_options(&settings(""), screen);
        assert_eq!(options.window_decorations, Some(WindowDecorations::Client));
        assert_eq!(
            options.window_background,
            WindowBackgroundAppearance::Transparent
        );
        assert_eq!(options.window_min_size, None);
        let bounds = options.window_bounds.unwrap().get_bounds();
        assert_eq!(bounds.size, size(px(275.), px(406.)));
        // A Mac draws one in the window, unless it is asked not to.
        let titlebar = options.titlebar.unwrap();
        assert!(titlebar.appears_transparent);
        assert_eq!(titlebar.title.unwrap(), "YTMusicFS");
    }

    /// The command looks only at its start which browser to use.
    #[gpui::test]
    fn another_browser_starts_the_command_again(cx: &TestAppContext) {
        let mut stage = Stage::new(&settings(""), cx);
        std::fs::write(stage.fake.path("folders.json"), "[]").unwrap();
        let music = stage.music();
        let ask = || music.folders(false).unwrap();
        let players = |stage: &Stage| {
            let calls = stage.fake.calls().into_iter();
            calls.filter(|call| call.starts_with("player")).count()
        };
        ask();
        stage.perform(Act::Preferences);
        stage.cx.run_until_parked();
        ask();
        assert_eq!(players(&stage), 1);
        // The first choice can be another one than the browser that was used without it.
        for (account, browser) in [(1, "firefox"), (2, "brave")] {
            std::fs::write(stage.fake.path("browser"), browser).unwrap();
            stage
                .fake
                .set_report(|report| report["browser"] = json!(browser));
            // The window looks for changes from time to time.
            for _ in 0..20 {
                stage.cx.executor().advance_clock(Duration::from_secs(1));
                stage.settle();
            }
            // Before anyone asks for something.
            assert_eq!((players(&stage), music.account()), (1, account));
            ask();
            assert_eq!(players(&stage), 0);
        }
        // So does a cache that was emptied under it.
        let panel = stage.others()[0].downcast::<Panel>().unwrap();
        for (change, name) in [
            (
                Panel::refresh_lists as fn(&mut Panel, &mut Context<Panel>),
                "refresh",
            ),
            (Panel::clear_cache, "clear"),
        ] {
            let changed = panel.update(stage.cx, |panel, _, cx| change(panel, cx));
            changed.unwrap();
            stage.cx.run_until_parked();
            ask();
            assert_eq!(players(&stage), 1, "{name}");
        }
        assert_eq!(music.account(), 2);
    }

    #[gpui::test]
    fn the_player_is_ready_when_the_command_answers_and_it_was_drawn(cx: &TestAppContext) {
        let mut stage = Stage::new(&settings(""), cx);
        let player = stage.cx.window_handle().downcast::<Player>().unwrap();
        let wait = || cx.spawn(async move |mut cx| wait_until_ready(&mut cx, player).await);
        let ready = wait();
        cx.run_until_parked();
        assert_eq!(ready.now_or_never(), Some(Ok(())));

        stage.forget_pictures();
        let ready = wait();
        cx.executor().advance_clock(FRAME * 3);
        cx.run_until_parked();
        assert!(!ready.is_ready());
        stage.draw();
        cx.executor().advance_clock(FRAME);
        cx.run_until_parked();
        assert_eq!(ready.now_or_never(), Some(Ok(())));

        *stage.easel.trouble.lock().unwrap() = Some("No graphics");
        let ready = wait();
        cx.run_until_parked();
        assert_eq!(
            ready.now_or_never(),
            Some(Err("MilkDrop does not start: No graphics".into()))
        );

        stage
            .fake
            .answer("status", "echo 'It is broken.' >&2; exit 1");
        let ready = wait();
        cx.run_until_parked();
        assert_eq!(ready.now_or_never(), Some(Err("It is broken.".into())));
        stage.cx.update(|window, _| window.remove_window());
        let ready = wait();
        cx.run_until_parked();
        assert_eq!(
            ready.now_or_never(),
            Some(Err("The player was closed".into()))
        );
    }

    #[test]
    fn the_window_fits_in_the_middle_of_the_screen() {
        let bounds = |width: f32, height: f32| {
            let screen = Bounds::new(point(px(100.), px(0.)), size(px(width), px(height)));
            let bounds = options("YTMusicFS", panel::USUAL, screen)
                .window_bounds
                .unwrap()
                .get_bounds();
            assert_eq!(bounds.center(), screen.center());
            bounds.size
        };
        assert_eq!(bounds(1920., 1080.), panel::USUAL);
        let small = Size {
            height: px(600.),
            ..panel::USUAL
        };
        assert_eq!(bounds(1024., 600.), small);
    }
}
