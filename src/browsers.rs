//! The browsers on this computer that `yt-dlp` can read cookies from.

use std::path::Path;

use serde_json::{Value, json};

use crate::system::Platform;

/// What Firefox writes next to its profiles when it starts for the first time, and what the
/// browsers made from Chromium do. The folder alone says nothing: password managers and others
/// make it for browsers that are not there.
const FIREFOX: &str = "profiles.ini";
const CHROMIUM: &str = "Local State";

/// A browser, by its name for people and for `yt-dlp`, and where it keeps its profiles.
struct Browser {
    label: &'static str,
    name: &'static str,
    /// Is in the folder with the profiles once someone has used the browser.
    sign: &'static str,
    /// Inside the home folder.
    profiles: &'static [&'static str],
    /// The same on a Mac, inside `~/Library/Application Support`.
    mac: &'static str,
    /// The app's ID on Flathub, and its profiles inside the app's own folder. `yt-dlp` finds
    /// those of Firefox by itself.
    flatpak: Option<(&'static str, &'static str)>,
}

const BROWSERS: [Browser; 7] = [
    Browser {
        label: "Firefox",
        name: "firefox",
        sign: FIREFOX,
        profiles: &[
            ".mozilla/firefox",
            ".config/mozilla/firefox",
            "snap/firefox/common/.mozilla/firefox",
            ".var/app/org.mozilla.firefox/.mozilla/firefox",
            ".var/app/org.mozilla.firefox/config/mozilla/firefox",
        ],
        mac: "Firefox",
        flatpak: None,
    },
    Browser {
        label: "Chrome",
        name: "chrome",
        sign: CHROMIUM,
        profiles: &[".config/google-chrome"],
        mac: "Google/Chrome",
        flatpak: Some(("com.google.Chrome", "google-chrome")),
    },
    Browser {
        label: "Brave",
        name: "brave",
        sign: CHROMIUM,
        profiles: &[".config/BraveSoftware/Brave-Browser"],
        mac: "BraveSoftware/Brave-Browser",
        flatpak: Some(("com.brave.Browser", "BraveSoftware/Brave-Browser")),
    },
    Browser {
        label: "Chromium",
        name: "chromium",
        sign: CHROMIUM,
        profiles: &[".config/chromium"],
        mac: "Chromium",
        flatpak: Some(("org.chromium.Chromium", "chromium")),
    },
    Browser {
        label: "Edge",
        name: "edge",
        sign: CHROMIUM,
        profiles: &[".config/microsoft-edge"],
        mac: "Microsoft Edge",
        flatpak: Some(("com.microsoft.Edge", "microsoft-edge")),
    },
    Browser {
        label: "Vivaldi",
        name: "vivaldi",
        sign: CHROMIUM,
        profiles: &[".config/vivaldi"],
        mac: "Vivaldi",
        flatpak: Some(("com.vivaldi.Vivaldi", "vivaldi")),
    },
    Browser {
        label: "Opera",
        name: "opera",
        sign: CHROMIUM,
        profiles: &[".config/opera"],
        mac: "com.operasoftware.Opera",
        flatpak: Some(("com.opera.Opera", "opera")),
    },
];

/// The browsers that someone has used, as a label and a value for `--browser`.
///
/// Safari is not one of them: programs need a special permission to see its cookies, and macOS
/// can ask about it already when they look for the folder.
pub fn installed(platform: Platform, home: &Path) -> Vec<Value> {
    let mut found = Vec::new();
    for browser in &BROWSERS {
        let is_used = |profiles: &Path| profiles.join(browser.sign).is_file();
        if platform == Platform::Mac {
            let library = home.join("Library/Application Support");
            if is_used(&library.join(browser.mac)) {
                found.push(json!({"label": browser.label, "value": browser.name}));
            }
            continue;
        }
        let mut profiles = browser.profiles.iter();
        if profiles.any(|folder| is_used(&home.join(folder))) {
            found.push(json!({"label": browser.label, "value": browser.name}));
        }
        if let Some((app, folder)) = browser.flatpak {
            let profiles = home.join(".var/app").join(app).join("config").join(folder);
            if is_used(&profiles) {
                found.push(json!({
                    "label": format!("{} (Flatpak)", browser.label),
                    "value": format!("{}:{}", browser.name, profiles.display()),
                }));
            }
        }
    }
    found
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use super::*;

    #[test]
    fn only_browsers_that_someone_used_are_listed() {
        let home = tempfile::tempdir().unwrap();
        assert!(installed(Platform::Linux, home.path()).is_empty());
        let flatpak = ".var/app/com.brave.Browser/config/BraveSoftware/Brave-Browser";
        for (folder, file) in [
            ("snap/firefox/common/.mozilla/firefox", "profiles.ini"),
            (".config/BraveSoftware/Brave-Browser", "Local State"),
            (flatpak, "Local State"),
            (
                ".var/app/org.chromium.Chromium/config/chromium",
                "Local State",
            ),
            // Made by other programs, for browsers that are not there.
            (".config/microsoft-edge/NativeMessagingHosts", "app.json"),
            (
                ".var/app/com.google.Chrome/config/google-chrome/NativeMessagingHosts",
                "app.json",
            ),
        ] {
            let folder = home.path().join(folder);
            std::fs::create_dir_all(&folder).unwrap();
            std::fs::write(folder.join(file), "").unwrap();
        }
        let place = |folder: &str| home.path().join(folder).display().to_string();
        let chromium = place(".var/app/org.chromium.Chromium/config/chromium");
        assert_eq!(
            installed(Platform::Linux, home.path()),
            [
                json!({"label": "Firefox", "value": "firefox"}),
                json!({"label": "Brave", "value": "brave"}),
                json!({"label": "Brave (Flatpak)", "value": format!("brave:{}", place(flatpak))}),
                json!({"label": "Chromium (Flatpak)", "value": format!("chromium:{chromium}")}),
            ]
        );
    }

    #[test]
    fn every_browser_is_found_where_it_keeps_its_profiles() {
        let support = "Library/Application Support";
        for (file, value) in [
            ("Firefox/profiles.ini", "firefox"),
            ("Google/Chrome/Local State", "chrome"),
            ("BraveSoftware/Brave-Browser/Local State", "brave"),
            ("Chromium/Local State", "chromium"),
            ("Microsoft Edge/Local State", "edge"),
            ("Vivaldi/Local State", "vivaldi"),
            ("com.operasoftware.Opera/Local State", "opera"),
        ] {
            let home = tempfile::tempdir().unwrap();
            let file = home.path().join(support).join(file);
            std::fs::create_dir_all(file.parent().unwrap()).unwrap();
            std::fs::write(file, "").unwrap();
            let found = installed(Platform::Mac, home.path());
            assert_eq!(found.len(), 1, "{value}");
            assert_eq!(found[0]["value"], value);
            assert!(installed(Platform::Linux, home.path()).is_empty());
        }
        for (file, value) in [
            (".mozilla/firefox/profiles.ini", "firefox"),
            (".config/mozilla/firefox/profiles.ini", "firefox"),
            (".config/google-chrome/Local State", "chrome"),
            (".config/BraveSoftware/Brave-Browser/Local State", "brave"),
            (".config/chromium/Local State", "chromium"),
            (".config/microsoft-edge/Local State", "edge"),
            (".config/vivaldi/Local State", "vivaldi"),
            (".config/opera/Local State", "opera"),
        ] {
            let home = tempfile::tempdir().unwrap();
            let file = home.path().join(file);
            std::fs::create_dir_all(file.parent().unwrap()).unwrap();
            std::fs::write(file, "").unwrap();
            let found = installed(Platform::Linux, home.path());
            assert_eq!(found.len(), 1, "{value}");
            assert_eq!(found[0]["value"], value);
        }
    }
}
