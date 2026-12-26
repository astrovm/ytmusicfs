import re
s=open('gui/tests/window.rs').read()
i=s.index("    let mut tests: Vec"); j=i; k=s.index("    ExitCode::SUCCESS\n}\n", j)
body='''    let user = User::new();
    let song = include_bytes!("tone.m4a");
    let songs = [("a1", "First light", "The Examples", 245), ("a2", "Paper boats", "Nobody", 187), ("a3", "North", "The Examples", 301), ("a4", "Slow train", "Someone Else", 222), ("a5", "Radio on", "Nobody", 198)];
    for (id, ..) in songs { user.youtube.set_track(id, "141", song); }
    user.youtube.set_playlist("PL1", &songs);
    user.youtube.set_playlist("LM", &songs[..2]);
    user.youtube.set_answers("search", vec![Answer::Json(search(&songs))]);
    fs::write(user.programs.path().join("home"), user.home.path().to_str().unwrap()).unwrap();
    let folder = user.path("Library/Application Support/ytmusicfs");
    for folder in [folder, user.path(".config/ytmusicfs")] {
        fs::create_dir_all(&folder).unwrap();
        fs::write(folder.join("player.json"), r#"{"volume": 0}"#).unwrap();
    }
    let browser = user.path("Library/Application Support/BraveSoftware/Brave-Browser");
    fs::create_dir_all(&browser).unwrap();
    fs::write(browser.join("Local State"), "{}").unwrap();
    let (mut window, output) = user.open("", &[]);
    println!("pid {} home {}", window.id(), user.home.path().display());
    for line in output.lines().map_while(Result::ok) { println!("{line}"); }
    println!("ended {:?}", window.wait());
'''
s=s[:i]+body+s[k:]
s="#![allow(dead_code, unused_imports)]\n"+s if not s.startswith("//!") else s.replace("#![cfg(test)]","#![cfg(test)]\n#![allow(dead_code, unused_imports)]")
open('gui/tests/demo.rs','w').write(s)
c=open('gui/Cargo.toml').read()
if 'name = "demo"' not in c:
    c=c.replace('[[test]]\n','[[test]]\nname = "demo"\nharness = false\n\n[[test]]\n',1); open('gui/Cargo.toml','w').write(c)
