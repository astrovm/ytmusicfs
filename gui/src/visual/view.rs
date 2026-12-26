//! The window with MilkDrop.

use std::sync::Arc;
use std::time::{Duration, Instant};

use gpui::{
    ClickEvent, Context, Corners, Div, Entity, FocusHandle, KeyDownEvent, Pixels, RenderImage,
    Role, SharedString, Stateful, Window, WindowAppearance, WindowHandle, canvas, div, prelude::*,
    px, rgb,
};
use image::{Frame, ImageBuffer};

use super::show::{self, Artist, Picture, Step, Wish};
use crate::frame;
use crate::player::controls::Pane;
use crate::player::settings::{STAYS, Settings};
use crate::player::view::{act, key_name};
use crate::player::{Player, Services};
use crate::sound::deck::{Deck, State};
use crate::theme::Theme;
use crate::widgets::{Press, SPACE, button, row};

pub const NAME: &str = "MilkDrop";
/// The shortest time between two pictures. Most screens show 60 in a second.
const PAUSE: Duration = Duration::from_millis(11);
/// How long the buttons stay after the pointer moved.
const REST: Duration = Duration::from_secs(3);

pub struct Visual {
    player: Entity<Player>,
    /// The window of the player, for its keys.
    main: WindowHandle<Player>,
    deck: Arc<Deck>,
    focus: FocusHandle,
    /// Not here before it has started and while it draws.
    artist: Option<Artist>,
    image: Option<Arc<RenderImage>>,
    preset: SharedString,
    /// Why there are no pictures.
    trouble: Option<SharedString>,
    step: Option<Step>,
    /// When the last picture was drawn.
    drawn: Instant,
    /// When someone used the pointer or the keyboard here.
    touched: Instant,
}

impl Visual {
    pub fn new(
        player: Entity<Player>,
        main: WindowHandle<Player>,
        services: &Services,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
        let focus = cx.focus_handle();
        focus.focus(window, cx);
        let start = Arc::clone(&services.artist);
        let artist = cx.background_spawn(async move { start() });
        cx.spawn(async move |this, cx| {
            let artist = artist.await;
            this.update(cx, |this, cx| {
                match artist {
                    Ok(artist) => this.artist = Some(artist),
                    Err(error) => this.trouble = Some(format!("{error:#}").into()),
                }
                cx.notify();
            })
        })
        .detach();
        let now = cx.background_executor().now();
        Self {
            player,
            main,
            deck: Arc::clone(&services.deck),
            focus,
            artist: None,
            image: None,
            preset: SharedString::default(),
            trouble: None,
            step: None,
            drawn: now,
            touched: now,
        }
    }

    /// Draws the next picture in the background. It begins when the last one goes to the screen,
    /// so nothing is drawn while nobody sees the window.
    fn draw(&mut self, window: &Window, cx: &mut Context<Self>) {
        let Some(mut artist) = self.artist.take() else {
            return;
        };
        let now = cx.background_executor().now();
        let size = window.viewport_size();
        let pixels = |length: Pixels| f32::from(length) * window.scale_factor();
        let settings = &self.player.read(cx).settings;
        let wish = Wish {
            size: (pixels(size.width), pixels(size.height)),
            step: self.step.take(),
            stay: settings.stay.map(|stay| Duration::from_secs(stay.into())),
            hidden: settings.hidden_presets.clone(),
            sound: if self.deck.status().state == State::Playing {
                self.deck.heard(now)
            } else {
                Vec::new()
            },
            now,
        };
        let pause = PAUSE.saturating_sub(now - self.drawn);
        let pause = cx.background_executor().timer(pause);
        let picture = cx.background_spawn(async move {
            pause.await;
            let picture = artist(&wish);
            (artist, picture)
        });
        cx.spawn_in(window, async move |this, cx| {
            let (artist, picture) = picture.await;
            this.update_in(cx, |this, window, cx| {
                this.drawn = cx.background_executor().now();
                match picture {
                    Ok(picture) => {
                        this.artist = Some(artist);
                        this.put(picture, window);
                    }
                    Err(error) => this.trouble = Some(format!("{error:#}").into()),
                }
                cx.notify();
            })
        })
        .detach();
    }

    fn put(&mut self, picture: Picture, window: &mut Window) {
        let Picture {
            width,
            height,
            pixels,
            name,
        } = picture;
        self.preset = name.into();
        let buffer = ImageBuffer::from_raw(width, height, pixels).unwrap_or_default();
        let image = Arc::new(RenderImage::new([Frame::new(buffer)]));
        if let Some(old) = self.image.replace(image) {
            // Only fails for images that are not there.
            let _missing = window.drop_image(old);
        }
    }

    fn change(&self, cx: &mut Context<Self>, change: impl FnOnce(&mut Settings)) {
        self.player
            .update(cx, |player, _| change(&mut player.settings));
    }

    /// Goes on without this preset, also the next time.
    fn hide(&mut self, cx: &mut Context<Self>) {
        let name = self.preset.to_string();
        self.change(cx, |settings| {
            settings.hidden_presets.insert(name);
        });
        self.step = Some(Step::Next);
    }

    fn press(
        cx: &Context<Self>,
        press: impl Fn(&mut Self, &mut Window, &mut Context<Self>) + 'static,
    ) -> Option<Press> {
        Some(Box::new(cx.listener(
            move |this, event: &ClickEvent, window, cx| {
                if !event.is_keyboard() {
                    // The buttons stay as long as one of them has the keyboard.
                    this.focus.focus(window, cx);
                }
                press(this, window, cx);
                cx.notify();
            },
        )))
    }

    /// Whether nobody needs the buttons or the pointer now.
    fn is_quiet(&self, window: &Window, cx: &Context<Self>) -> bool {
        let rest = cx.background_executor().now() - self.touched;
        rest >= REST && self.focus.is_focused(window)
    }

    /// Returns whether the key means something here.
    fn type_key(&mut self, name: &str, window: &mut Window, cx: &mut Context<Self>) -> bool {
        if !self.focus.is_focused(window) && ["enter", "space"].contains(&name) {
            // It presses that button.
            return false;
        }
        match name {
            "space" => self.step = Some(Step::Next),
            "backspace" => self.step = Some(Step::Previous),
            "h" => self.step = Some(Step::Cut),
            "alt-enter" | "f11" => window.toggle_fullscreen(),
            "escape" if window.is_fullscreen() => window.toggle_fullscreen(),
            "escape" | "ctrl-shift-k" => window.remove_window(),
            "tab" => window.focus_next(cx),
            "shift-tab" => window.focus_prev(cx),
            name => {
                let Some(act) = act(name, Pane::Main) else {
                    return false;
                };
                let done = self
                    .main
                    .update(cx, |player, window, cx| player.perform(act, window, cx));
                return done.is_ok();
            }
        }
        true
    }

    /// The name of the preset and the buttons.
    fn bar(&self, theme: Theme, window: &Window, cx: &Context<Self>) -> Stateful<Div> {
        let settings = &self.player.read(cx).settings;
        let step = |step| Self::press(cx, move |this, _, _| this.step = Some(step));
        let hide = Self::press(cx, |this, _, cx| this.hide(cx));
        let stay = Self::press(cx, |this, _, cx| {
            this.change(cx, |settings| {
                let now = STAYS.iter().position(|(stay, _)| *stay == settings.stay);
                settings.stay = STAYS[(now.unwrap_or(0) + 1) % STAYS.len()].0;
            });
        });
        let all = Self::press(cx, |this, _, cx| {
            this.change(cx, |settings| settings.hidden_presets.clear());
        });
        let whole = Self::press(cx, |_, window, _| window.toggle_fullscreen());
        let is_last = settings.hidden_presets.len() + 1 >= show::count();
        let stays = STAYS.iter().find(|(stay, _)| *stay == settings.stay);
        let stays = stays.map_or("", |stay| stay.1);
        let whole_name = if window.is_fullscreen() {
            "Leave full screen"
        } else {
            "Full screen"
        };
        let buttons = [
            button("previous", "Previous", false, theme, step(Step::Previous)),
            button("next", "Next", false, theme, step(Step::Next)),
            button("stay", stays, false, theme, stay),
            button(
                "hide",
                "Do not show again",
                false,
                theme,
                hide.filter(|_| !is_last),
            ),
        ];
        let all = button("all", "Show all again", false, theme, all);
        let all = (!settings.hidden_presets.is_empty()).then_some(all);
        let whole = button("whole", whole_name, false, theme, whole);
        let buttons = buttons.into_iter().chain(all).chain([whole]);
        div()
            .id("bar")
            .occlude()
            .absolute()
            .bottom_0()
            .left_0()
            .w_full()
            .p(SPACE)
            .flex()
            .flex_col()
            .gap_2()
            .bg(gpui::Hsla::from(theme.background).opacity(0.8))
            .text_color(theme.text)
            .child(
                div()
                    .id("preset")
                    .role(Role::Label)
                    .aria_label(self.preset.clone())
                    .truncate()
                    .child(self.preset.clone()),
            )
            .child(row(buttons.map(IntoElement::into_any_element)))
    }
}

impl Render for Visual {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        self.draw(window, cx);
        let theme = Theme::of(WindowAppearance::Dark);
        let is_quiet = self.is_quiet(window, cx);
        let image = self.image.clone();
        let picture = canvas(
            |_, _, _| {},
            move |place, (), window, _| {
                if let Some(image) = image {
                    let corners = Corners::default();
                    let _too_large = window.paint_image(place, place, corners, image, 0, false);
                }
            },
        );
        let picture = div()
            .id("picture")
            .role(Role::Image)
            .aria_label(NAME)
            .absolute()
            .size_full()
            .child(picture.size_full())
            .on_click(|event, window, _| {
                if event.click_count() == 2 {
                    window.toggle_fullscreen();
                }
            });
        let trouble = self.trouble.clone().map(|trouble| {
            div()
                .id("trouble")
                .role(Role::Alert)
                .aria_label(trouble.clone())
                .p(SPACE)
                .text_color(theme.bad)
                .child(trouble)
        });
        let body = div()
            .id("milkdrop")
            .size_full()
            .relative()
            .bg(rgb(0))
            .track_focus(&self.focus)
            .on_mouse_move(cx.listener(|this, _, _, cx| {
                this.touched = cx.background_executor().now();
            }))
            .on_key_down(cx.listener(|this, event: &KeyDownEvent, window, cx| {
                if this.type_key(&key_name(&event.keystroke), window, cx) {
                    cx.stop_propagation();
                }
            }))
            .child(picture)
            .children(trouble)
            .child(
                self.bar(theme, window, cx)
                    .when(is_quiet, |bar| bar.opacity(0.)),
            );
        if window.is_fullscreen() {
            window.set_client_inset(px(0.));
            return div().size_full().child(body);
        }
        frame::around(NAME, body, theme, window)
    }
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use super::*;
    use crate::player::controls::Act;
    use crate::player::tests::{Stage, nodes, settings};
    use gpui::{KeyUpEvent, Keystroke, Modifiers, MouseButton, TestAppContext, VisualTestContext};
    use gpui::{MouseDownEvent, point, size};

    /// The window with MilkDrop, and the player it belongs to.
    struct Wall {
        stage: Stage,
        visual: Entity<Visual>,
        cx: &'static mut VisualTestContext,
    }

    impl Wall {
        fn new(settings: &Settings, cx: &TestAppContext) -> Self {
            Self::with(Stage::new(settings, cx))
        }

        fn with(mut stage: Stage) -> Self {
            stage.perform(Act::Milkdrop);
            let cx = stage.other();
            cx.simulate_accessibility_activation();
            let window = stage.others()[0].downcast::<Visual>().unwrap();
            let visual = window.update(cx, |_, _, cx| cx.entity()).unwrap();
            let mut wall = Self { stage, visual, cx };
            wall.wait(PAUSE);
            wall
        }

        fn wait(&mut self, time: Duration) {
            self.cx.executor().advance_clock(time);
            self.stage.settle();
        }

        /// What the window wanted for the next picture.
        fn wish(&mut self) -> Wish {
            // The one that is on its way does not know yet what changed.
            self.wait(PAUSE);
            self.stage.easel.wishes.lock().unwrap().clear();
            self.wait(PAUSE);
            let wishes = self.stage.easel.wishes.lock().unwrap();
            wishes.last().unwrap().clone()
        }

        /// Which steps it asked for since the last time.
        fn steps(&mut self) -> Vec<Step> {
            for _ in 0..3 {
                self.wait(PAUSE);
            }
            let mut wishes = self.stage.easel.wishes.lock().unwrap();
            wishes.drain(..).filter_map(|wish| wish.step).collect()
        }

        fn keys(&mut self, keys: &'static str) {
            for key in keys.split(' ') {
                self.cx.simulate_keystrokes(key);
                let keystroke = Keystroke::parse(key).unwrap();
                if self.is_open() {
                    self.cx.simulate_event(KeyUpEvent { keystroke });
                }
            }
            self.stage.settle();
        }

        fn click(&mut self, name: &'static str) {
            let bounds = self.cx.debug_bounds(name);
            let bounds = bounds.unwrap_or_else(|| panic!("no {name}"));
            self.cx.simulate_click(bounds.center(), Modifiers::none());
            self.stage.settle();
        }

        fn has(&mut self, name: &'static str) -> bool {
            self.cx.debug_bounds(name).is_some()
        }

        fn is_open(&self) -> bool {
            !self.stage.others().is_empty()
        }

        fn is_whole(&mut self) -> bool {
            self.cx.update(|window, _| window.is_fullscreen())
        }

        fn is_quiet(&mut self) -> bool {
            let visual = self.visual.clone();
            self.cx
                .update(|window, cx| visual.update(cx, |visual, cx| visual.is_quiet(window, cx)))
        }
    }

    #[gpui::test]
    fn pictures_follow_each_other(cx: &TestAppContext) {
        let mut wall = Wall::new(&settings("tone"), cx);
        let picture = |wall: &mut Wall| {
            let image = wall
                .visual
                .read_with(wall.cx, |visual, _| visual.image.clone());
            let image = image.unwrap();
            assert_eq!(image.size(0), size(2.into(), 1.into()));
            let bytes = image.as_bytes(0).unwrap();
            assert!(bytes.len() == 8 && bytes.iter().all(|byte| *byte == bytes[0]));
            bytes[0]
        };
        let first = picture(&mut wall);
        // The next one needs some time.
        wall.wait(PAUSE.checked_sub(Duration::from_millis(1)).unwrap());
        assert_eq!(picture(&mut wall), first);
        wall.wait(Duration::from_millis(1));
        assert_eq!(picture(&mut wall), first + 1);
        let pictures = nodes(wall.cx, NAME).into_iter();
        assert_eq!(pictures.filter(|node| node["role"] == "Image").count(), 1);
        assert_eq!(nodes(wall.cx, "Ana - Blue").len(), 1);

        let scale = wall.cx.update(|window, _| window.scale_factor());
        let now = wall.cx.executor().now();
        let wish = wall.wish();
        assert_eq!(wish.size, (800. * scale, 600. * scale));
        assert_eq!(
            (wish.step, wish.stay),
            (None, Some(Duration::from_secs(30)))
        );
        assert!(wish.hidden.is_empty() && wish.now > now);
        assert!(wish.sound.is_empty());
        wall.stage.perform(Act::Play);
        wall.stage.listen(0.5);
        let is_loud = |wish: &Wish| wish.sound.iter().flatten().any(|ear| ear.abs() > 0.1);
        assert!(is_loud(&wall.wish()));
        // The last sound does not stay.
        wall.stage.perform(Act::Pause);
        wall.stage.settle();
        assert!(wall.wish().sound.is_empty());
    }

    #[gpui::test]
    fn keys_change_the_preset(cx: &TestAppContext) {
        let mut wall = Wall::new(&settings("tone"), cx);
        assert_eq!(wall.steps(), []);
        wall.keys("space");
        assert_eq!(wall.steps(), [Step::Next]);
        wall.keys("backspace");
        assert_eq!(wall.steps(), [Step::Previous]);
        wall.keys("h");
        assert_eq!(wall.steps(), [Step::Cut]);
        // Others are for the player.
        assert_eq!(wall.stage.state(), State::Stopped);
        wall.keys("x a");
        assert_eq!(wall.stage.state(), State::Playing);
        wall.keys("up");
        assert_eq!(wall.stage.read(|player| player.settings.volume), 82);
        // On a button, these press it.
        wall.keys("tab tab space");
        assert_eq!(wall.steps(), [Step::Next]);
        wall.keys("shift-tab enter");
        assert_eq!(wall.steps(), [Step::Previous]);
        // The rest is as before.
        wall.keys("h");
        assert_eq!(wall.steps(), [Step::Cut]);
    }

    #[gpui::test]
    fn buttons_change_the_preset(cx: &TestAppContext) {
        let mut wall = Wall::new(&settings(""), cx);
        assert_eq!(wall.steps(), []);
        wall.click("Next");
        assert_eq!(wall.steps(), [Step::Next]);
        // The keyboard is not on the button after that.
        wall.keys("backspace space");
        assert_eq!(wall.steps(), [Step::Next]);
        wall.click("Previous");
        assert_eq!(wall.steps(), [Step::Previous]);

        for (before, after) in [
            ("Each for 30 seconds", Some(60)),
            ("Each for 1 minute", Some(300)),
            ("Each for 5 minutes", None),
            ("Each until I change it", Some(10)),
            ("Each for 10 seconds", Some(30)),
        ] {
            wall.click(before);
            assert_eq!(wall.wish().stay, after.map(Duration::from_secs));
        }

        assert!(!wall.has("Show all again"));
        wall.steps();
        wall.click("Do not show again");
        let hidden = wall
            .stage
            .read(|player| player.settings.hidden_presets.clone());
        assert_eq!(hidden.into_iter().collect::<Vec<_>>(), ["Ana - Blue"]);
        assert_eq!(wall.steps(), [Step::Next]);
        assert_eq!(wall.wish().hidden.len(), 1);
        wall.click("Show all again");
        assert!(wall.wish().hidden.is_empty() && !wall.has("Show all again"));
    }

    #[gpui::test]
    fn the_last_preset_stays(cx: &TestAppContext) {
        let hidden = (0..148).map(|number| number.to_string());
        let hidden = Settings {
            hidden_presets: hidden.collect(),
            ..settings("")
        };
        let mut wall = Wall::new(&hidden, cx);
        let mut hide = || {
            wall.click("Do not show again");
            wall.stage.player.update(wall.cx, |player, _| {
                let hidden = &mut player.settings.hidden_presets;
                let count = hidden.len();
                // The next one has the same name here.
                if hidden.remove("Ana - Blue") {
                    hidden.insert("148".into());
                }
                count
            })
        };
        assert_eq!((hide(), hide()), (149, 149));
        let hidden = wall
            .stage
            .read(|player| player.settings.hidden_presets.clone());
        assert!(!hidden.contains("Ana - Blue"));
    }

    #[gpui::test]
    fn it_fills_the_screen(cx: &TestAppContext) {
        let mut wall = Wall::new(&settings(""), cx);
        for key in ["f11", "alt-enter"] {
            wall.keys(key);
            assert!(wall.is_whole() && wall.has("Leave full screen"), "{key}");
            wall.keys(key);
            assert!(!wall.is_whole() && wall.has("Full screen"), "{key}");
        }
        wall.click("Full screen");
        // This only leaves the full screen first.
        wall.keys("escape");
        assert!(wall.is_open() && !wall.is_whole());
        for (click_count, is_whole) in [(1, false), (2, true), (1, true), (2, false)] {
            let position = point(px(200.), px(200.));
            wall.cx.simulate_event(MouseDownEvent {
                button: MouseButton::Left,
                position,
                modifiers: Modifiers::none(),
                click_count,
                first_mouse: false,
            });
            wall.cx.simulate_event(gpui::MouseUpEvent {
                button: MouseButton::Left,
                position,
                modifiers: Modifiers::none(),
                click_count,
            });
            assert_eq!(wall.is_whole(), is_whole, "{click_count}");
        }
        wall.keys("escape");
        assert!(!wall.is_open());
        // It opens and closes with the same keys.
        wall.stage.keys("ctrl-shift-k");
        let mut wall = Wall {
            cx: wall.stage.other(),
            ..wall
        };
        wall.keys("ctrl-shift-k");
        assert!(!wall.is_open());
    }

    #[gpui::test]
    fn the_buttons_go_away(cx: &TestAppContext) {
        let mut wall = Wall::new(&settings(""), cx);
        let rest = |wall: &mut Wall| {
            wall.wait(REST.checked_sub(Duration::from_millis(1)).unwrap());
            let before = wall.is_quiet();
            wall.wait(Duration::from_millis(1));
            (before, wall.is_quiet())
        };
        wall.wait(REST);
        assert!(wall.is_quiet());
        let place = point(px(100.), px(100.));
        wall.cx.simulate_mouse_move(place, None, Modifiers::none());
        assert_eq!(rest(&mut wall), (false, true));
        // Not while one of them has the keyboard.
        wall.keys("tab");
        assert!(!wall.is_quiet());
        assert_eq!(rest(&mut wall), (false, false));
    }

    #[gpui::test]
    fn it_says_why_there_are_no_pictures(cx: &TestAppContext) {
        let stage = Stage::new(&settings(""), cx);
        let trouble = |stage: &Stage, trouble| *stage.easel.trouble.lock().unwrap() = trouble;
        trouble(&stage, Some("No graphics"));
        let mut wall = Wall::with(stage);
        let alert = |wall: &mut Wall, words: &str| {
            let nodes = nodes(wall.cx, words);
            nodes.len() == 1 && nodes[0]["role"] == "Alert"
        };
        assert!(alert(&mut wall, "No graphics"));
        wall.keys("escape");

        trouble(&wall.stage, None);
        let mut wall = Wall::with(wall.stage);
        assert!(!alert(&mut wall, "It broke"));
        trouble(&wall.stage, Some("It broke"));
        wall.wait(PAUSE);
        wall.wait(PAUSE);
        assert!(alert(&mut wall, "It broke"));
        // It does not try again.
        wall.stage.easel.wishes.lock().unwrap().clear();
        trouble(&wall.stage, None);
        assert_eq!(wall.steps().len(), 0);
        assert!(wall.stage.easel.wishes.lock().unwrap().is_empty());
    }
}
