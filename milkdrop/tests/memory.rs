//! In a program of its own, because other tests would use memory at the same time.
#![cfg(test)]

use std::path::Path;
use std::process::Command;

use milkdrop::Milkdrop;

/// The memory of this program, in megabytes.
fn memory() -> u64 {
    let id = std::process::id().to_string();
    let output = Command::new("ps").args(["-o", "rss=", "-p", &id]).output();
    let kilobytes = String::from_utf8(output.unwrap().stdout).unwrap();
    kilobytes.trim().parse::<u64>().unwrap() / 1024
}

/// Opens and closes it a few times.
fn open_and_close(times: usize) {
    // projectM keeps the whole text, and reads up to 1 MB.
    let preset = format!("[preset00]\nnothing={}\n", "a".repeat(1_000_000));
    for _ in 0..times {
        let mut milkdrop = Milkdrop::new(Path::new("/")).unwrap();
        milkdrop.resize(512, 512).unwrap();
        assert!(milkdrop.show(preset.as_bytes(), false).unwrap());
        milkdrop.draw().unwrap();
    }
}

#[test]
fn nothing_is_left_when_it_closes() {
    // The graphics keep some memory for the next time.
    open_and_close(20);
    let before = memory();
    open_and_close(60);
    let after = memory();
    assert!(after < before + 25, "{before} MB became {after} MB");
}
