//! Colors, for a light and a dark desktop.

use gpui::{Rgba, WindowAppearance, rgb};

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Theme {
    pub background: Rgba,
    pub card: Rgba,
    pub border: Rgba,
    pub text: Rgba,
    /// Explanations, which still have to be easy to read.
    pub muted: Rgba,
    pub accent: Rgba,
    pub on_accent: Rgba,
    /// A control under the pointer.
    pub hover: Rgba,
    pub good: Rgba,
    pub bad: Rgba,
}

impl Theme {
    /// The colors that fit the desktop.
    pub fn of(desktop: WindowAppearance) -> Self {
        match desktop {
            WindowAppearance::Dark | WindowAppearance::VibrantDark => Self::dark(),
            WindowAppearance::Light | WindowAppearance::VibrantLight => Self::light(),
        }
    }

    fn light() -> Self {
        Self {
            background: rgb(0xf4_f4_f7),
            card: rgb(0xff_ff_ff),
            border: rgb(0xd9_d9_e0),
            text: rgb(0x1b_1b_22),
            muted: rgb(0x5a_5a_66),
            accent: rgb(0x6a_3f_d0),
            on_accent: rgb(0xff_ff_ff),
            hover: rgb(0xea_ea_f0),
            good: rgb(0x16_70_3c),
            bad: rgb(0xb3_26_1e),
        }
    }

    fn dark() -> Self {
        Self {
            background: rgb(0x16_16_1b),
            card: rgb(0x21_21_28),
            border: rgb(0x3a_3a_45),
            text: rgb(0xee_ee_f3),
            muted: rgb(0xab_ab_b8),
            accent: rgb(0x7a_52_e0),
            on_accent: rgb(0xff_ff_ff),
            hover: rgb(0x2e_2e_38),
            good: rgb(0x4c_d0_87),
            bad: rgb(0xff_8a_80),
        }
    }
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use super::*;

    /// How well one color can be read on another, from 1 to 21 (WCAG 2).
    fn contrast(one: Rgba, other: Rgba) -> f32 {
        let light = |color: Rgba| {
            let part = |value: f32| {
                if value <= 0.040_45 {
                    value / 12.92
                } else {
                    ((value + 0.055) / 1.055).powf(2.4)
                }
            };
            0.2126 * part(color.r) + 0.7152 * part(color.g) + 0.0722 * part(color.b) + 0.05
        };
        let (one, other) = (light(one), light(other));
        one.max(other) / one.min(other)
    }

    #[test]
    fn every_text_can_be_read() {
        for theme in [Theme::light(), Theme::dark()] {
            assert!(contrast(theme.on_accent, theme.accent) >= 4.5);
            for text in [theme.text, theme.muted, theme.good, theme.bad] {
                for behind in [theme.background, theme.card, theme.hover] {
                    let contrast = contrast(text, behind);
                    assert!(contrast >= 4.5, "{text:?} on {behind:?}: {contrast}");
                }
            }
        }
    }

    #[test]
    fn the_colors_follow_the_desktop() {
        for desktop in [WindowAppearance::Light, WindowAppearance::VibrantLight] {
            assert_eq!(Theme::of(desktop), Theme::light());
        }
        for desktop in [WindowAppearance::Dark, WindowAppearance::VibrantDark] {
            assert_eq!(Theme::of(desktop), Theme::dark());
        }
        assert_ne!(Theme::light(), Theme::dark());
    }
}
