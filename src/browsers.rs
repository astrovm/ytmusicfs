//! The browsers on this computer that `yt-dlp` can read cookies from.

use std::path::Path;

use serde_json::{Value, json};

/// A browser, by its name for people and for `yt-dlp`, and where it keeps its profiles.
struct Browser {
    label: &'static str,
    name: &'static str,
    /// Inside the home folder.
    profiles: &'static [&'static str],
    /// The app's ID on Flathub, and its profiles inside the app's own folder. `yt-dlp` finds
    /// those of Firefox by itself.
    flatpak: Option<(&'static str, &'static str)>,
}

const BROWSERS: [Browser; 7] = [
    Browser {
        label: "Firefox",
        name: "firefox",
        profiles: &[
            ".mozilla/firefox",
            ".config/mozilla/firefox",
            "snap/firefox/common/.mozilla/firefox",
            ".var/app/org.mozilla.firefox/.mozilla/firefox",
            ".var/app/org.mozilla.firefox/config/mozilla/firefox",
        ],
        flatpak: None,
    },
    Browser {
        label: "Chrome",
        name: "chrome",
        profiles: &[".config/google-chrome"],
        flatpak: Some(("com.google.Chrome", "google-chrome")),
    },
    Browser {
        label: "Brave",
        name: "brave",
        profiles: &[".config/BraveSoftware/Brave-Browser"],
        flatpak: Some(("com.brave.Browser", "BraveSoftware/Brave-Browser")),
    },
    Browser {
        label: "Chromium",
        name: "chromium",
        profiles: &[".config/chromium"],
        flatpak: Some(("org.chromium.Chromium", "chromium")),
    },
    Browser {
        label: "Edge",
        name: "edge",
        profiles: &[".config/microsoft-edge"],
        flatpak: Some(("com.microsoft.Edge", "microsoft-edge")),
    },
    Browser {
        label: "Vivaldi",
        name: "vivaldi",
        profiles: &[".config/vivaldi"],
        flatpak: Some(("com.vivaldi.Vivaldi", "vivaldi")),
    },
    Browser {
        label: "Opera",
        name: "opera",
        profiles: &[".config/opera"],
        flatpak: Some(("com.opera.Opera", "opera")),
    },
];

/// The browsers that someone has used, as a label and a value for `--browser`.
pub fn installed(home: &Path) -> Vec<Value> {
    let mut found = Vec::new();
    for browser in &BROWSERS {
        if browser
            .profiles
            .iter()
            .any(|folder| home.join(folder).is_dir())
        {
            found.push(json!({"label": browser.label, "value": browser.name}));
        }
        if let Some((app, folder)) = browser.flatpak {
            let profiles = home.join(".var/app").join(app).join("config").join(folder);
            if profiles.is_dir() {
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
    fn only_browsers_with_profiles_are_listed() {
        let home = tempfile::tempdir().unwrap();
        assert!(installed(home.path()).is_empty());
        let flatpak = ".var/app/com.brave.Browser/config/BraveSoftware/Brave-Browser";
        for folder in [
            "snap/firefox/common/.mozilla/firefox",
            ".config/BraveSoftware/Brave-Browser",
            flatpak,
            ".var/app/org.chromium.Chromium/config/chromium",
        ] {
            std::fs::create_dir_all(home.path().join(folder)).unwrap();
        }
        // A file is not a profile.
        std::fs::write(home.path().join(".config/opera"), "").unwrap();
        let place = |folder: &str| home.path().join(folder).display().to_string();
        let chromium = place(".var/app/org.chromium.Chromium/config/chromium");
        assert_eq!(
            installed(home.path()),
            [
                json!({"label": "Firefox", "value": "firefox"}),
                json!({"label": "Brave", "value": "brave"}),
                json!({"label": "Brave (Flatpak)", "value": format!("brave:{}", place(flatpak))}),
                json!({"label": "Chromium (Flatpak)", "value": format!("chromium:{chromium}")}),
            ]
        );
    }
}
