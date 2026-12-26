//! The window of YTMusicFS. It controls the `ytmusicfs` command, and neither browses nor plays
//! music.

#![cfg_attr(coverage_nightly, feature(coverage_attribute))]

pub mod backend;
mod frame;
pub mod panel;
mod theme;
mod widgets;
pub mod window;
