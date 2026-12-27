//! How large the windows are. That is less than what someone chose while the screen has no place
//! for it, and nothing is lost: with more place, it is as they chose again.

use gpui::{Pixels, Size};

use super::controls::{self, Pane, STEP};
use super::settings::{ORIGINAL, SIZES, Settings};

/// How many steps a window has more than the smallest one, to the right and down.
pub type Steps = (i32, i32);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Layout {
    /// One of [`SIZES`], in percent.
    pub size: u16,
    pub list: Steps,
    pub panel: Steps,
}

impl Layout {
    /// Everything in this size, or in the largest one that fits on a screen. The desktop does not
    /// always say how large that is.
    #[must_use]
    pub fn new(settings: &Settings, size: u16, screen: Option<Size<Pixels>>) -> Self {
        let in_size = |size, list, panel| Self::in_size(settings, screen, size, list, panel);
        let list = (settings.columns, settings.rows);
        let panel = |list| controls::panel(settings, list);
        let smaller = SIZES.into_iter().rev().filter(|other| *other < size);
        let mut sizes = std::iter::once(size).chain(smaller);
        let found = sizes.find_map(|size| in_size(size, list, panel(list)));
        found.unwrap_or_else(|| {
            // No size is small enough, so the windows are.
            let space = space(screen, ORIGINAL);
            let needs = |list, panel| {
                let size = ORIGINAL;
                controls::whole_of(settings, &Self { size, list, panel })
            };
            let last = |most: i32, fits: &dyn Fn(i32) -> bool| {
                (0..=most).rev().find(|steps| fits(*steps)).unwrap_or(0)
            };
            let rows = last(list.1, &|rows| needs((list.0, rows), (0, 0)).1 <= space.1);
            let panel_rows = panel((list.0, rows)).1;
            let panel_rows = last(panel_rows, &|down| {
                needs((list.0, rows), (0, down)).1 <= space.1
            });
            let columns = last(list.0, &|columns| {
                needs((columns, rows), (0, panel_rows)).0 <= space.0
            });
            let list = (columns, rows);
            let panel = (panel(list).0, panel_rows);
            in_size(ORIGINAL, list, panel).unwrap_or(Self {
                size: ORIGINAL,
                list,
                panel: (0, panel_rows),
            })
        })
    }

    /// Everything in exactly this size, if it fits. MilkDrop gets narrower for that.
    fn in_size(
        settings: &Settings,
        screen: Option<Size<Pixels>>,
        size: u16,
        list: Steps,
        panel: Steps,
    ) -> Option<Self> {
        let space = space(screen, size);
        let narrow = Self {
            size,
            list,
            panel: (0, panel.1),
        };
        let needed = controls::whole_of(settings, &narrow);
        if needed.0 > space.0 || needed.1 > space.1 {
            return None;
        }
        let free = controls::right_of(Pane::Milkdrop, settings, &narrow)
            .map_or(panel.0, |right| (space.0 - right) / STEP.0);
        Some(Self {
            panel: (panel.0.min(free), panel.1),
            ..narrow
        })
    }

    #[must_use]
    pub const fn steps(&self, pane: Pane) -> Steps {
        match pane {
            Pane::Main | Pane::Equalizer => (0, 0),
            Pane::List => self.list,
            Pane::Milkdrop => self.panel,
        }
    }
}

/// How many pixels of a skin fit on a screen in this size.
fn space(screen: Option<Size<Pixels>>, size: u16) -> (i32, i32) {
    let Some(screen) = screen else {
        return (i32::MAX, i32::MAX);
    };
    let zoom = f32::from(size) / 100.;
    let most = |length| {
        let length = f32::from(length);
        let pixels = ((length + 0.5) / zoom).floor() as i32;
        // It is rounded in the window too.
        pixels - i32::from((pixels as f32 * zoom).round() > length)
    };
    (most(screen.width), most(screen.height))
}
