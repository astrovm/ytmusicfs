//! In a program of its own, because nothing draws after this.

use std::path::Path;

use milkdrop::Milkdrop;

#[test]
fn nothing_is_drawn_after_the_end() {
    let mut milkdrop = Milkdrop::new(Path::new("/")).unwrap();
    milkdrop.resize(16, 16).unwrap();
    milkdrop.draw().unwrap();
    // It waits for whoever draws.
    let draws = std::thread::spawn(move || {
        let mut count = 0;
        while milkdrop.draw().is_ok() {
            count += 1;
        }
        (milkdrop, count)
    });
    std::thread::sleep(std::time::Duration::from_millis(200));
    milkdrop::end();
    let (mut milkdrop, count) = draws.join().unwrap();
    assert!(count > 0);

    let error = "The program ends";
    assert_eq!(milkdrop.draw().unwrap_err().to_string(), error);
    let new = Milkdrop::new(Path::new("/"));
    assert_eq!(new.err().unwrap().to_string(), error);
    // This leaves the graphics alone.
    drop(milkdrop);
}
