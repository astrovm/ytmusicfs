//! The window with MilkDrop.

use std::cell::Cell;
use std::rc::Rc;
use std::time::{Duration, Instant};

use gpui::accesskit::ActionData;
use gpui::{
    AccessibleAction, App, ClickEvent, Context, Corners, Div, Entity, FocusHandle, KeyDownEvent,
    MouseDownEvent, MouseMoveEvent, Pixels, Role, Size, Stateful, Window, WindowAppearance,
    WindowHandle, canvas, div, prelude::*, px, rgb,
};

use super::film::{Film, Seen, can_hide};
use super::show::Step;
use crate::frame;
use crate::player::Player;
use crate::player::controls::{Act, Pane};
use crate::player::settings::{STAYS, Settings};
use crate::player::view::{act, key_name};
use crate::theme::Theme;
use crate::widgets::{Press, SPACE, button, row};

pub const NAME: &str = "MilkDrop";
/// What it is called while it shows one.
pub const VIDEO: &str = "Video";
/// Fills the screen, or not anymore.
pub const WHOLE: &str = "Full screen";
pub const LEAVE_WHOLE: &str = "Leave full screen";
/// How long the buttons stay after the pointer moved.
const REST: Duration = Duration::from_secs(3);

pub struct Visual {
    player: Entity<Player>,
    /// The window of the player, for its keys.
    main: WindowHandle<Player>,
    film: Entity<Film>,
    seen: Seen,
    focus: FocusHandle,
    /// The name of the preset and the buttons, to know when one of them has the keyboard.
    bar: FocusHandle,
    /// How much of the window the picture has. The desktop can leave the frame to the window.
    size: Rc<Cell<Size<Pixels>>>,
    /// When someone used the pointer or the keyboard here.
    touched: Instant,
    /// Whether the pointer went down while the buttons were not there.
    is_waking: bool,
    /// It is only here to fill the screen, and the pictures go back to the player after that.
    is_for_whole: bool,
    /// Whether it fills the screen now.
    pub is_whole: bool,
    /// What the desktop calls this window.
    name: &'static str,
}

impl Visual {
    pub fn new(
        player: Entity<Player>,
        main: WindowHandle<Player>,
        film: Entity<Film>,
        is_for_whole: bool,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
        let focus = cx.focus_handle();
        focus.focus(window, cx);
        // A button that is gone or disabled takes the focus with it.
        cx.on_focus_lost(window, |this, window, cx| this.focus.focus(window, cx))
            .detach();
        cx.observe(&film, |_, _, cx| cx.notify()).detach();
        if is_for_whole {
            window.toggle_fullscreen();
        }
        let now = cx.background_executor().now();
        Self {
            player,
            main,
            film,
            seen: Seen::default(),
            focus,
            bar: cx.focus_handle(),
            size: Rc::new(Cell::new(window.viewport_size())),
            touched: now,
            is_waking: false,
            is_for_whole,
            is_whole: false,
            name: NAME,
        }
    }

    fn change(&self, cx: &mut Context<Self>, change: impl FnOnce(&mut Settings, &mut App)) {
        self.player
            .update(cx, |player, cx| change(&mut player.settings, cx));
    }

    /// A button that does something when it `is_on`.
    fn button(
        id: &'static str,
        name: &'static str,
        is_on: bool,
        cx: &Context<Self>,
        press: impl Fn(&mut Self, &mut Window, &mut Context<Self>) + 'static,
    ) -> Stateful<Div> {
        let press = Rc::new(press);
        let read = press_with(cx.entity(), Rc::clone(&press));
        let click = cx.listener(move |this, event: &ClickEvent, window, cx| {
            this.touched = cx.background_executor().now();
            // Nobody points at a button that is not there. This only shows it.
            if event.is_keyboard() || !this.is_waking {
                press(this, window, cx);
            }
            cx.notify();
        });
        let click = is_on.then(|| Box::new(click) as Press);
        let theme = Theme::of(WindowAppearance::Dark);
        button(id, name, false, theme, click).when(is_on, |button| {
            button.on_a11y_action(AccessibleAction::Click, read)
        })
    }

    fn move_pointer(&mut self, _: &MouseMoveEvent, _: &mut Window, cx: &mut Context<Self>) {
        self.touched = cx.background_executor().now();
    }

    /// The buttons stay as long as one of them has the keyboard, so none gets it from the pointer.
    fn wake(&mut self, _: &MouseDownEvent, window: &mut Window, cx: &mut Context<Self>) {
        self.is_waking = self.is_quiet(window, cx);
        self.touched = cx.background_executor().now();
        self.focus.focus(window, cx);
        window.prevent_default();
    }

    /// Whether nobody needs the buttons or the pointer now.
    fn is_quiet(&self, window: &Window, cx: &Context<Self>) -> bool {
        let rest = cx.background_executor().now() - self.touched;
        rest >= REST && !self.bar.contains_focused(window, cx)
    }

    /// Does something in the player. Returns whether that is still there.
    fn perform(&self, act: Act, cx: &mut Context<Self>) -> bool {
        let done = self
            .main
            .update(cx, |player, window, cx| player.perform(act, window, cx));
        done.is_ok()
    }

    fn step(&self, step: Step, cx: &mut Context<Self>) {
        self.film.update(cx, |film, _| film.step = Some(step));
    }

    /// Fills the screen, or not anymore.
    pub fn fill_screen(&self, window: &mut Window) {
        if self.is_for_whole && window.is_fullscreen() {
            window.remove_window();
        } else {
            window.toggle_fullscreen();
        }
    }

    /// Closes the window. MilkDrop can go on in the player.
    fn close(&self, goes_on: bool, window: &mut Window, cx: &mut Context<Self>) {
        self.change(cx, |settings, _| settings.has_milkdrop = goes_on);
        window.remove_window();
    }

    /// Returns whether the key means something here.
    fn type_key(&mut self, name: &str, window: &mut Window, cx: &mut Context<Self>) -> bool {
        if !self.focus.is_focused(window) && ["enter", "space"].contains(&name) {
            // It presses that button.
            return false;
        }
        match name {
            "space" => self.step(Step::Next, cx),
            "backspace" => self.step(Step::Previous, cx),
            "h" => self.step(Step::Cut, cx),
            "alt-enter" | "f11" => self.fill_screen(window),
            "escape" if window.is_fullscreen() => self.fill_screen(window),
            "escape" => window.remove_window(),
            "ctrl-shift-k" => self.close(false, window, cx),
            "tab" => window.focus_next(cx),
            "shift-tab" => window.focus_prev(cx),
            name => {
                let Some(act) = act(name, Pane::Main) else {
                    return false;
                };
                return self.perform(act, cx);
            }
        }
        true
    }

    /// The name of the preset and the buttons.
    fn bar(&self, theme: Theme, window: &Window, cx: &Context<Self>) -> Stateful<Div> {
        let settings = &self.player.read(cx).settings;
        let film = self.film.read(cx);
        let (preset, is_video) = (film.preset, film.is_video());
        let can_hide = can_hide(preset, settings);
        let stays = STAYS.iter().find(|(stay, _)| *stay == settings.stay);
        let stays = stays.map_or("", |stay| stay.1);
        let whole = if window.is_fullscreen() {
            LEAVE_WHOLE
        } else {
            WHOLE
        };
        let step = |id, name, step| {
            Self::button(id, name, true, cx, move |this, _, cx| this.step(step, cx))
        };
        let buttons = [
            step("previous", "Previous", Step::Previous),
            step("next", "Next", Step::Next),
            Self::button("stay", stays, true, cx, |this, _, cx| {
                this.change(cx, |settings, _| {
                    let now = STAYS.iter().position(|(stay, _)| *stay == settings.stay);
                    settings.stay = STAYS[(now.unwrap_or(0) + 1) % STAYS.len()].0;
                });
            }),
            Self::button("hide", "Do not show again", can_hide, cx, |this, _, cx| {
                let film = this.film.clone();
                this.change(cx, |settings, cx| {
                    film.update(cx, |film, _| film.hide(settings));
                });
            }),
        ];
        let all = (!settings.hidden_presets.is_empty()).then(|| {
            Self::button("all", "Show all again", true, cx, |this, _, cx| {
                this.change(cx, |settings, _| settings.hidden_presets.clear());
            })
        });
        let video = if settings.shows_video {
            "Show MilkDrop"
        } else {
            "Show the video"
        };
        let video = Self::button("video", video, true, cx, |this, _, cx| {
            this.perform(Act::Video, cx);
        });
        let whole = Self::button("whole", whole, true, cx, |this, window, _| {
            this.fill_screen(window);
        });
        let back = (!self.is_for_whole).then(|| {
            Self::button(
                "back",
                "Show in the player",
                true,
                cx,
                |this, window, cx| {
                    this.close(true, window, cx);
                },
            )
        });
        // Those of the presets mean nothing for a video.
        let presets = buttons.into_iter().chain(all).filter(|_| !is_video);
        let buttons = presets.chain([video, whole]).chain(back);
        div()
            .id("bar")
            .track_focus(&self.bar)
            .occlude()
            .on_mouse_move(cx.listener(Self::move_pointer))
            .capture_any_mouse_down(cx.listener(Self::wake))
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
                    .aria_label(preset)
                    .truncate()
                    .child(preset),
            )
            .child(row(buttons.map(IntoElement::into_any_element)))
    }
}

/// Presses a button for a screen reader, which finds it whether it can be seen or not.
fn press_with<F>(
    visual: Entity<Visual>,
    press: Rc<F>,
) -> impl FnMut(Option<&ActionData>, &mut Window, &mut App) + 'static
where
    F: Fn(&mut Visual, &mut Window, &mut Context<Visual>) + 'static,
{
    move |_, window, cx| {
        visual.update(cx, |visual, cx| {
            press(visual, window, cx);
            cx.notify();
        });
    }
}

impl Render for Visual {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let pixels = |length: Pixels| f32::from(length) * window.scale_factor();
        let place = self.size.get().map(pixels);
        let settings = &self.player.read(cx).settings;
        let (stay, hidden) = (settings.stay, settings.hidden_presets.clone());
        self.film
            .update(cx, |film, cx| film.draw(place, stay, hidden, cx));
        let film = self.film.read(cx);
        let name = if film.is_video() { VIDEO } else { NAME };
        if std::mem::replace(&mut self.name, name) != name {
            window.set_window_title(name);
        }
        let (shot, trouble) = (self.seen.update(Some(film), window), film.trouble());
        let theme = Theme::of(WindowAppearance::Dark);
        let is_quiet = self.is_quiet(window, cx);
        let size = Rc::clone(&self.size);
        let picture = canvas(
            move |place, _, _| size.set(place.size),
            move |place, (), window, _| {
                if let Some(shot) = shot {
                    let place = shot.place(place);
                    let corners = Corners::default();
                    let _too_large =
                        window.paint_image(place, place, corners, shot.image, 0, false);
                }
            },
        );
        let picture = div()
            .id("picture")
            .role(Role::Image)
            .aria_label(name)
            .absolute()
            .size_full()
            .child(picture.size_full())
            .on_click(cx.listener(|this, event: &ClickEvent, window, _| {
                if event.click_count() == 2 {
                    this.fill_screen(window);
                }
            }));
        let trouble = trouble.map(|trouble| {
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
            .on_mouse_move(cx.listener(Self::move_pointer))
            .child(picture)
            .children(trouble)
            .child(
                self.bar(theme, window, cx)
                    .when(is_quiet, |bar| bar.opacity(0.)),
            );
        self.is_whole = window.is_fullscreen();
        let whole = if self.is_whole {
            window.set_client_inset(px(0.));
            div().size_full().child(body)
        } else {
            frame::around(name, body, theme, window)
        };
        // The frame has a button too.
        whole.on_key_down(cx.listener(|this, event: &KeyDownEvent, window, cx| {
            if this.type_key(&key_name(&event.keystroke), window, cx) {
                cx.stop_propagation();
            }
        }))
    }
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use super::*;
    use crate::frame::tests::focus_the_frame;
    use crate::player::tests::{Stage, nodes, settings};
    use crate::sound::deck::State;
    use crate::visual::film::PAUSE;
    use crate::visual::show::{self, Wish};
    use gpui::{KeyUpEvent, Keystroke, Modifiers, MouseButton, TestAppContext, VisualTestContext};
    use gpui::{point, size};
    use std::collections::BTreeSet;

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
            stage.perform(Act::OwnWindow);
            let cx = stage.other();
            cx.simulate_accessibility_activation();
            let window = stage.others()[0].downcast::<Visual>().unwrap();
            let visual = window.update(cx, |_, _, cx| cx.entity()).unwrap();
            let mut wall = Self { stage, visual, cx };
            wall.wait(PAUSE);
            wall
        }

        /// Another window after this one was closed.
        fn again(self) -> Self {
            let mut stage = self.stage;
            // Only this test still has it.
            drop(self.visual);
            stage.draw();
            Self::with(stage)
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
            let visual = wall.visual.clone();
            let image = wall.cx.update(|window, cx| {
                visual.update(cx, |visual, cx| {
                    visual.seen.update(Some(visual.film.read(cx)), window)
                })
            });
            let image = image.unwrap().image;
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
        let hears = |wall: &mut Wall| {
            wall.steps();
            wall.stage.listen(0.5);
            wall.wait(PAUSE);
            let is_loud = |wish: &Wish| wish.sound.iter().flatten().any(|ear| ear.abs() > 0.1);
            let wishes = wall.stage.easel.wishes.lock().unwrap();
            wishes.iter().any(is_loud)
        };
        for _ in 0..2 {
            assert!(hears(&mut wall));
            // The last sound does not stay when nothing new arrives.
            wall.wait(Duration::from_secs(5));
            assert!(wall.wish().sound.is_empty());
        }
        wall.stage.perform(Act::Pause);
        assert!(!hears(&mut wall));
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
        let mut wall = Wall::new(&settings(""), cx);
        let mut hide = |left: usize| {
            let names = show::names().skip(left).map(String::from);
            // Another version had this one.
            let hidden: BTreeSet<_> = names.chain(["gone".into()]).collect();
            wall.stage.player.update(wall.cx, |player, _| {
                player.settings.hidden_presets = hidden;
            });
            wall.wait(PAUSE);
            wall.click("Do not show again");
            let hidden = |player: &Player| player.settings.hidden_presets.contains("Ana - Blue");
            wall.stage.read(hidden)
        };
        assert_eq!((hide(1), hide(2)), (false, true));
    }

    #[gpui::test]
    fn only_what_someone_has_seen_is_hidden(cx: &TestAppContext) {
        let stage = Stage::new(&settings(""), cx);
        *stage.easel.trouble.lock().unwrap() = Some("No graphics");
        let mut wall = Wall::with(stage);
        wall.click("Do not show again");
        let hidden = wall
            .stage
            .read(|player| player.settings.hidden_presets.len());
        assert_eq!(hidden, 0);
    }

    #[gpui::test]
    fn a_button_that_is_not_there_only_appears(cx: &TestAppContext) {
        let mut wall = Wall::new(&settings(""), cx);
        wall.wait(REST);
        wall.steps();
        assert!(wall.is_quiet());
        let next = wall.cx.debug_bounds("Next").unwrap().center();
        // Without a movement before it.
        let click = |wall: &mut Wall| {
            for is_down in [true, false] {
                let (button, modifiers) = (MouseButton::Left, Modifiers::none());
                if is_down {
                    wall.cx.simulate_mouse_down(next, button, modifiers);
                } else {
                    wall.cx.simulate_mouse_up(next, button, modifiers);
                }
            }
            wall.stage.settle();
        };
        click(&mut wall);
        assert_eq!((wall.is_quiet(), wall.steps()), (false, vec![]));
        click(&mut wall);
        assert_eq!(wall.steps(), [Step::Next]);
        // A screen reader still finds it.
        wall.wait(REST);
        assert!(wall.is_quiet());
        let mut press = press_with(
            wall.visual.clone(),
            Rc::new(
                |visual: &mut Visual, _: &mut Window, cx: &mut Context<Visual>| {
                    visual.step(Step::Cut, cx);
                },
            ),
        );
        wall.cx.update(|window, cx| press(None, window, cx));
        assert_eq!(wall.steps(), [Step::Cut]);
    }

    #[gpui::test]
    fn a_button_that_goes_away_leaves_the_keyboard(cx: &TestAppContext) {
        let mut wall = Wall::new(&settings(""), cx);
        let has_keyboard = |wall: &mut Wall| {
            wall.steps();
            wall.keys("h");
            let steps = wall.steps();
            wall.wait(REST);
            steps == [Step::Cut] && wall.is_quiet()
        };
        wall.keys("tab tab tab tab");
        // Only one is left, so this button cannot be pressed anymore.
        let hidden = show::names().skip(1).map(String::from).collect();
        wall.stage.player.update(wall.cx, |player, _| {
            player.settings.hidden_presets = hidden;
        });
        assert!(has_keyboard(&mut wall));
        wall.keys("tab tab tab tab enter");
        assert!(wall.wish().hidden.is_empty() && !wall.has("Show all again"));
        assert!(has_keyboard(&mut wall));
    }

    #[gpui::test]
    fn the_pointer_leaves_the_keyboard(cx: &TestAppContext) {
        let mut wall = Wall::new(&settings(""), cx);
        let next = wall.cx.debug_bounds("Next").unwrap().center();
        let elsewhere = point(px(100.), px(100.));
        for (button, end) in [(MouseButton::Right, next), (MouseButton::Left, elsewhere)] {
            // Also after someone used the keyboard.
            wall.keys("tab");
            wall.cx.simulate_mouse_down(next, button, Modifiers::none());
            wall.cx.simulate_mouse_up(end, button, Modifiers::none());
            assert_eq!(wall.steps(), []);
            wall.wait(REST);
            assert!(wall.is_quiet(), "{button:?}");
        }
    }

    #[gpui::test]
    fn the_button_of_the_frame_leaves_the_keyboard(cx: &TestAppContext) {
        let mut wall = Wall::new(&settings(""), cx);
        focus_the_frame(wall.cx);
        wall.wait(REST);
        assert!(wall.is_quiet());
        wall.keys("h");
        assert_eq!(wall.steps(), [Step::Cut]);
        // The next button is one of the others.
        wall.keys("tab");
        wall.wait(REST);
        assert!(!wall.is_quiet());
        wall.keys("shift-tab enter");
        assert!(!wall.is_open());
    }

    #[gpui::test]
    fn pictures_are_as_large_as_their_place(cx: &TestAppContext) {
        let mut wall = Wall::new(&settings(""), cx);
        wall.visual.read_with(wall.cx, |visual, _| {
            visual.size.set(size(px(10.), px(20.)));
        });
        let scale = wall.cx.update(|window, _| window.scale_factor());
        wall.stage.easel.wishes.lock().unwrap().clear();
        // The first one was on its way.
        wall.wait(PAUSE);
        wall.wait(PAUSE);
        let next = wall.stage.easel.wishes.lock().unwrap()[1].size;
        assert_eq!(next, (10. * scale, 20. * scale));
        assert_eq!(wall.wish().size, (800. * scale, 600. * scale));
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
        // The keys that open it in the player close it.
        let mut wall = wall.again();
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
        // Not while someone moves over them.
        let place = wall.cx.debug_bounds("Next").unwrap().center();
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
        let mut wall = wall.again();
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
