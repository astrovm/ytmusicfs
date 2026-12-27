//! The browsers on this computer that `yt-dlp` can read cookies from.

use std::path::{Path, PathBuf};

use serde_json::{Value, json};

use crate::system::{FILES_AND_FOLDERS, FULL_DISK_ACCESS, Platform, Privacy};

/// What Firefox writes next to its profiles when it starts for the first time, and what the
/// browsers made from Chromium do. The folder alone says nothing: password managers and others
/// make it for browsers that are not there.
const FIREFOX: &str = "profiles.ini";
const CHROMIUM: &str = "Local State";

/// Where programs on a Mac keep their data, inside the home folder.
const SUPPORT: &str = "Library/Application Support";
/// The same for the cookies of Safari.
const SAFARI: &str = "Library/Containers/com.apple.Safari/Data/Library/Cookies";

/// A browser, by its name for people and for `yt-dlp`, and where it keeps its profiles.
struct Browser {
    label: &'static str,
    name: &'static str,
    /// Is in the folder with the profiles once someone has used the browser.
    sign: &'static str,
    /// Inside the home folder.
    profiles: &'static [&'static str],
    /// The same on a Mac, inside [`SUPPORT`].
    mac: &'static str,
    /// The app's ID on a Mac.
    app: &'static str,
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
        app: "org.mozilla.firefox",
        flatpak: None,
    },
    Browser {
        label: "Chrome",
        name: "chrome",
        sign: CHROMIUM,
        profiles: &[".config/google-chrome"],
        mac: "Google/Chrome",
        app: "com.google.Chrome",
        flatpak: Some(("com.google.Chrome", "google-chrome")),
    },
    Browser {
        label: "Brave",
        name: "brave",
        sign: CHROMIUM,
        profiles: &[".config/BraveSoftware/Brave-Browser"],
        mac: "BraveSoftware/Brave-Browser",
        app: "com.brave.Browser",
        flatpak: Some(("com.brave.Browser", "BraveSoftware/Brave-Browser")),
    },
    Browser {
        label: "Chromium",
        name: "chromium",
        sign: CHROMIUM,
        profiles: &[".config/chromium"],
        mac: "Chromium",
        app: "org.chromium.Chromium",
        flatpak: Some(("org.chromium.Chromium", "chromium")),
    },
    Browser {
        label: "Edge",
        name: "edge",
        sign: CHROMIUM,
        profiles: &[".config/microsoft-edge"],
        mac: "Microsoft Edge",
        app: "com.microsoft.edgemac",
        flatpak: Some(("com.microsoft.Edge", "microsoft-edge")),
    },
    Browser {
        label: "Vivaldi",
        name: "vivaldi",
        sign: CHROMIUM,
        profiles: &[".config/vivaldi"],
        mac: "Vivaldi",
        app: "com.vivaldi.Vivaldi",
        flatpak: Some(("com.vivaldi.Vivaldi", "vivaldi")),
    },
    Browser {
        label: "Opera",
        name: "opera",
        sign: CHROMIUM,
        profiles: &[".config/opera"],
        mac: "com.operasoftware.Opera",
        app: "com.operasoftware.Opera",
        flatpak: Some(("com.opera.Opera", "opera")),
    },
];

/// The browsers that someone has used, as a label and a value for `--browser`.
///
/// Safari is not one of them: programs need a special permission to see its cookies, and macOS
/// can ask about it already when they look for the folder.
pub fn installed(platform: Platform, home: &Path, privacy: Privacy) -> Vec<Value> {
    let mut found = Vec::new();
    for browser in &BROWSERS {
        let is_used = |profiles: &Path| profiles.join(browser.sign).is_file();
        if platform == Platform::Mac {
            let profiles = home.join(SUPPORT).join(browser.mac);
            // What an app left behind stays closed, and no setting opens it.
            let can_open = || (privacy.has_app)(browser.app) || !(privacy.refuses)(&profiles);
            if is_used(&profiles) && can_open() {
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

/// What `yt-dlp` reads of a browser on a Mac. macOS refuses that until someone allows it, and it
/// never asks.
#[derive(Clone, Debug)]
pub struct Guard {
    label: &'static str,
    folder: PathBuf,
    /// macOS only has a switch for this browser while its app is there. Without one here, it needs
    /// the switch for everything.
    app: Option<&'static str>,
    /// Whether the key to the cookies is in the keychain.
    has_key: bool,
    privacy: Privacy,
}

impl Guard {
    /// `browser` is what `yt-dlp` takes: `NAME`, `NAME:PROFILE` or `NAME:/its/folder`. After
    /// those can come `::CONTAINER`, and after the name `+KEYRING`.
    pub fn new(platform: Platform, home: &Path, privacy: Privacy, browser: &str) -> Option<Self> {
        if platform == Platform::Linux {
            return None;
        }
        let (browser, _) = browser.split_once("::").unwrap_or((browser, ""));
        let (name, profile) = browser.split_once(':').unwrap_or((browser, ""));
        let (name, _) = name.split_once('+').unwrap_or((name, ""));
        let is_it = |other: &str| name.eq_ignore_ascii_case(other);
        let known = BROWSERS.iter().find(|browser| is_it(browser.name));
        let (label, folder, app, has_key) = match known {
            Some(known) => (
                known.label,
                home.join(SUPPORT).join(known.mac),
                Some(known.app),
                known.sign == CHROMIUM,
            ),
            None if is_it("safari") => ("Safari", home.join(SAFARI), None, false),
            None => return None,
        };
        Some(Self {
            label,
            folder: match profile.strip_prefix("~/") {
                Some(inside) => home.join(inside),
                None if profile.contains('/') => profile.into(),
                None => folder,
            },
            app,
            has_key,
            privacy,
        })
    }

    /// What keeps `yt-dlp` from reading this browser, and what helps.
    pub fn problem(&self) -> Option<String> {
        let Self {
            label,
            app,
            privacy,
            ..
        } = self;
        if !(privacy.refuses)(&self.folder) {
            return None;
        }
        let who = privacy.who();
        let refusal = format!("macOS does not let YTMusicFS read the data of {label}");
        Some(match app {
            Some(app) if (privacy.has_app)(app) => {
                format!("{refusal}. Turn on {label} for {who} in {FILES_AND_FOLDERS}.")
            }
            Some(_) => {
                format!("{refusal}, because {label} is not installed. Choose another browser.")
            }
            None => format!("{refusal}. Turn on {who} in {FULL_DISK_ACCESS}."),
        })
    }

    /// Why macOS can ask a question while `yt-dlp` reads the cookies.
    pub const fn hint(&self) -> &'static str {
        if self.has_key {
            ". macOS can ask for your password, because it has the key to them in your keychain."
        } else {
            ""
        }
    }

    /// What happened when `security`, which `yt-dlp` asks for the key, did not get it.
    pub fn no_key(&self) -> String {
        format!(
            "macOS did not give YTMusicFS the key to the cookies of {}. Try again, and enter the \
             password of your Mac when macOS asks for it.",
            self.label
        )
    }
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use super::*;

    const PRIVACY: Privacy = Privacy {
        has_app: |app| app != "org.mozilla.firefox",
        refuses: |folder| folder.join("refused").exists(),
        in_terminal: false,
    };

    #[test]
    fn only_browsers_that_someone_used_are_listed() {
        let home = tempfile::tempdir().unwrap();
        assert!(installed(Platform::Linux, home.path(), PRIVACY).is_empty());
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
            installed(Platform::Linux, home.path(), PRIVACY),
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
            let found = installed(Platform::Mac, home.path(), PRIVACY);
            assert_eq!(found.len(), 1, "{value}");
            assert_eq!(found[0]["value"], value);
            assert!(installed(Platform::Linux, home.path(), PRIVACY).is_empty());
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
            let found = installed(Platform::Linux, home.path(), PRIVACY);
            assert_eq!(found.len(), 1, "{value}");
            assert_eq!(found[0]["value"], value);
        }
    }

    fn write(file: &Path) {
        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        std::fs::write(file, "").unwrap();
    }

    #[test]
    fn a_mac_offers_no_browser_that_it_never_opens() {
        let home = tempfile::tempdir().unwrap();
        let support = home.path().join("Library/Application Support");
        let offered = || {
            let found = installed(Platform::Mac, home.path(), PRIVACY);
            let names = found.into_iter().map(|browser| browser["value"].clone());
            names.collect::<Vec<_>>()
        };
        let [firefox, brave] =
            ["Firefox", "BraveSoftware/Brave-Browser"].map(|it| support.join(it));
        write(&firefox.join("profiles.ini"));
        write(&brave.join("Local State"));
        // Before macOS 27, anyone could read what Firefox left behind.
        assert_eq!(offered(), ["firefox", "brave"]);
        write(&firefox.join("refused"));
        write(&brave.join("refused"));
        assert_eq!(offered(), ["brave"]);
    }

    #[test]
    fn a_mac_says_how_to_allow_a_browser() {
        let home = tempfile::tempdir().unwrap();
        let guard = |browser: &str, in_terminal: bool| {
            let privacy = Privacy {
                in_terminal,
                ..PRIVACY
            };
            Guard::new(Platform::Mac, home.path(), privacy, browser)
        };
        let support = home.path().join("Library/Application Support");
        let cookies = "Library/Containers/com.apple.Safari/Data/Library/Cookies";
        let own = home.path().join("own");
        let own_brave = format!("brave:{}", own.display());
        let files = "in System Settings > Privacy & Security > Files & Folders.";
        for (browser, folder, says) in [
            (
                "Brave",
                support.join("BraveSoftware/Brave-Browser"),
                format!(" of Brave. Turn on Brave for YTMusicFS {files}"),
            ),
            (
                "edge:Profile 1",
                support.join("Microsoft Edge"),
                format!(" of Edge. Turn on Edge for YTMusicFS {files}"),
            ),
            (
                own_brave.as_str(),
                own,
                format!(" of Brave. Turn on Brave for YTMusicFS {files}"),
            ),
            (
                "chrome+keychain:~/mine",
                home.path().join("mine"),
                format!(" of Chrome. Turn on Chrome for YTMusicFS {files}"),
            ),
            (
                "vivaldi::Work",
                support.join("Vivaldi"),
                format!(" of Vivaldi. Turn on Vivaldi for YTMusicFS {files}"),
            ),
            (
                "firefox",
                support.join("Firefox"),
                " of Firefox, because Firefox is not installed. Choose another browser.".into(),
            ),
            (
                "safari",
                home.path().join(cookies),
                " of Safari. Turn on YTMusicFS in System Settings > Privacy & Security > Full \
                 Disk Access."
                    .into(),
            ),
        ] {
            let problem = |in_terminal| guard(browser, in_terminal).unwrap().problem();
            assert_eq!(problem(false), None, "{browser}");
            write(&folder.join("refused"));
            let expected = format!("macOS does not let YTMusicFS read the data{says}");
            assert_eq!(problem(false), Some(expected.clone()), "{browser}");
            let expected = expected.replace("for YTMusicFS", "for your terminal");
            let expected = expected.replace("on YTMusicFS", "on your terminal");
            assert_eq!(problem(true), Some(expected), "{browser}");
        }
        assert!(guard("other", false).is_none());
        assert!(Guard::new(Platform::Linux, home.path(), PRIVACY, "brave").is_none());
    }
}
