//! The parts the pages are made of.

use std::cell::Cell;
use std::rc::Rc;

use gpui::accesskit::Live;
use gpui::{
    AnyElement, App, Bounds, ClickEvent, Div, ElementId, Pixels, Role, SharedString, Stateful,
    Toggled, Window, canvas, div, prelude::*, px, rems,
};

use crate::backend::settings_page;
use crate::theme::Theme;

/// What pressing a control does.
pub type Press = Box<dyn Fn(&ClickEvent, &mut Window, &mut App)>;

/// The height of everything that can be pressed: 48 pixels at the usual text size.
const HEIGHT: f32 = 3.;
/// The space around things. It does not grow with the text, which needs the room.
pub const SPACE: Pixels = px(16.);

/// How large the text of a window is, in pixels. All that has text grows with it.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct TextSize(pub f32);

impl TextSize {
    pub const USUAL: Self = Self(16.);
    const LARGEST: f32 = 32.;
    const STEP: f32 = 2.;

    #[must_use]
    pub const fn larger(self) -> Self {
        Self((self.0 + Self::STEP).min(Self::LARGEST))
    }

    #[must_use]
    pub const fn smaller(self) -> Self {
        Self((self.0 - Self::STEP).max(Self::USUAL.0))
    }

    pub fn apply(self, window: &mut Window) {
        window.set_rem_size(px(self.0));
    }
}

/// How many times larger a text is than another one.
impl std::ops::Div for TextSize {
    type Output = f32;

    fn div(self, other: Self) -> f32 {
        self.0 / other.0
    }
}

/// Asks the control that has the keyboard where it is.
#[derive(Clone, Debug, Default, PartialEq, gpui::Action)]
#[action(namespace = ytmusicfs, no_json)]
pub struct FindFocus {
    pub place: Cell<Bounds<Pixels>>,
}

/// Scrolls the page by this many times its height.
#[derive(Clone, Debug, PartialEq, gpui::Action)]
#[action(namespace = ytmusicfs, no_json)]
pub struct Scroll(pub f32);

/// Makes a screen reader say the name of this element whenever it appears or changes.
pub fn announced(element: Stateful<Div>, live: Live) -> Stateful<Div> {
    element.a11y_synthetic_children(move |tree| tree.parent_node().set_live(live))
}

/// Text that a screen reader finds as well.
pub fn text(id: &'static str, words: impl Into<SharedString>) -> gpui::Text {
    gpui::Text::new(id.into(), words.into())
}

/// A control that can be pressed with the pointer, the keyboard and a screen reader. Without
/// something to do it is shown as disabled.
pub fn control(
    id: impl Into<ElementId>,
    name: &str,
    role: Role,
    theme: Theme,
    press: Option<Press>,
) -> Stateful<Div> {
    let selector = name.to_owned();
    let control = div()
        .id(id)
        .debug_selector(|| selector)
        .role(role)
        .aria_label(name.to_owned())
        .min_h(rems(HEIGHT))
        .max_w_full()
        .flex_none()
        .flex()
        .items_center()
        .justify_center()
        .rounded_lg()
        .border_2()
        .border_color(gpui::transparent_black());
    match press {
        Some(press) => {
            let place = Rc::new(Cell::new(Bounds::default()));
            let measured = Rc::clone(&place);
            let measure = canvas(move |bounds, _, _| measured.set(bounds), |_, (), _, _| {});
            control
                .child(measure.absolute().inset_0().size_full())
                .on_action(move |find: &FindFocus, _, cx| {
                    find.place.set(place.get());
                    cx.propagate();
                })
                .tab_index(0)
                .cursor_pointer()
                .focus_visible(move |style| style.border_color(theme.text))
                .on_click(press)
        }
        None => control
            .opacity(0.5)
            .a11y_synthetic_children(|tree| tree.parent_node().set_disabled()),
    }
}

/// A button. The `main` one is what most people want next.
pub fn button(
    id: impl Into<ElementId>,
    name: impl Into<SharedString>,
    main: bool,
    theme: Theme,
    press: Option<Press>,
) -> Stateful<Div> {
    let (name, enabled) = (name.into(), press.is_some());
    control(id, &name, Role::Button, theme, press)
        .px(SPACE)
        .child(name)
        .map(|button| {
            if main {
                button.bg(theme.accent).text_color(theme.on_accent)
            } else {
                button.bg(theme.card).border_color(theme.border)
            }
        })
        .when(enabled && main, |button| {
            button.hover(|style| style.opacity(0.9))
        })
        .when(enabled && !main, |button| {
            button.hover(move |style| style.bg(theme.hover))
        })
}

/// The button for a message that names a page of macOS's settings.
pub fn settings_button(message: &str, theme: Theme) -> Option<Stateful<Div>> {
    let page = settings_page(message)?;
    let open: Press = Box::new(move |_, _, cx| cx.open_url(page));
    let name = "Open System Settings";
    Some(button("system-settings", name, true, theme, Some(open)))
}

/// One of several choices.
pub fn choice(
    id: impl Into<ElementId>,
    name: &str,
    role: Role,
    chosen: bool,
    theme: Theme,
    press: Option<Press>,
) -> Stateful<Div> {
    control(id, name, role, theme, press)
        .px(SPACE)
        .child(SharedString::from(name.to_owned()))
        .map(|choice| match role {
            Role::Tab => choice.aria_selected(chosen),
            _ => choice.aria_toggled(if chosen {
                Toggled::True
            } else {
                Toggled::False
            }),
        })
        .map(|choice| {
            if chosen {
                choice.bg(theme.accent).text_color(theme.on_accent)
            } else {
                choice
                    .bg(theme.card)
                    .border_color(theme.border)
                    .hover(move |style| style.bg(theme.hover))
            }
        })
}

/// Something that is on or off, with its name to the left.
pub fn switch(
    id: impl Into<ElementId>,
    name: impl Into<SharedString>,
    on: bool,
    theme: Theme,
    press: Option<Press>,
) -> Stateful<Div> {
    let knob = div().size(rems(1.25)).rounded_full().bg(theme.on_accent);
    let track = div()
        .flex()
        .items_center()
        .w(rems(2.75))
        .h(rems(1.5))
        .p(rems(0.125))
        .rounded_full()
        .bg(if on { theme.accent } else { theme.muted })
        .when(on, |track| track.justify_end())
        .child(knob);
    let name = name.into();
    control(id, &name, Role::Switch, theme, press)
        .aria_toggled(if on { Toggled::True } else { Toggled::False })
        .justify_between()
        .child(name)
        .child(track)
}

/// A group of things that belong together, under a title.
pub fn card(id: &'static str, title: impl Into<SharedString>, theme: Theme) -> Stateful<Div> {
    let title = title.into();
    div()
        .id(id)
        .flex()
        .flex_col()
        .flex_none()
        .gap_3()
        .p(SPACE)
        .rounded_xl()
        .bg(theme.card)
        .border(px(1.))
        .border_color(theme.border)
        .child(
            div()
                .id("title")
                .role(Role::Heading)
                .aria_level(2)
                .aria_label(title.clone())
                .font_weight(gpui::FontWeight::SEMIBOLD)
                .child(title),
        )
}

/// Controls side by side, or below each other in a narrow window.
pub fn row(controls: impl IntoIterator<Item = AnyElement>) -> Div {
    div().flex().flex_wrap().gap_2().children(controls)
}
