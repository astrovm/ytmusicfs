//! The windows of YTMusicFS: a player that looks like Winamp, and the settings. All music comes
//! from the `ytmusicfs` command.

#![cfg_attr(coverage_nightly, feature(coverage_attribute))]

pub mod backend;
mod field;
pub mod finder;
mod frame;
pub mod panel;
pub mod player;
pub mod skin;
pub mod sound;
mod theme;
pub mod visual;
mod widgets;
pub mod window;
