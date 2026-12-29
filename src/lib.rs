//! Mounts a YouTube Music library as a folder.

// Lets coverage skip the tests themselves.
#![cfg_attr(all(coverage_nightly, test), feature(coverage_attribute))]

pub mod api;
pub mod audio;
pub mod browsers;
pub mod cli;
pub mod config;
pub mod fs;
pub mod fuse;
pub mod library;
pub mod logging;
pub mod mount;
pub mod player;
pub mod reader;
pub mod repair;
pub mod service;
pub mod skins;
pub mod stats;
pub mod store;
pub mod streams;
pub mod system;
pub mod tasks;
pub mod tools;
pub mod util;
pub mod video;
pub mod ytdlp;
