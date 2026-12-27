//! Where settings live, and how they are read and written.

use std::fs::File;
use std::io;
use std::path::{Path, PathBuf};

use log::warn;
use serde_json::{Map, Value};

pub const MOUNT_POINT: &str = "last_mount_point";
pub const BROWSER: &str = "last_browser";

/// Settings and mount state, as JSON objects in the user's folders.
pub struct Config {
    pub cache_dir: PathBuf,
    pub config_file: PathBuf,
    mount_state_file: PathBuf,
}

pub fn default_cache_dir(home: &Path) -> PathBuf {
    home.join(".cache/ytmusicfs")
}

pub fn log_file(home: &Path) -> PathBuf {
    default_cache_dir(home).join("logs/ytmusicfs.log")
}

impl Config {
    /// Creates the folders, so later reads and writes only touch files.
    pub fn new(home: &Path, cache_dir: Option<PathBuf>) -> io::Result<Self> {
        let cache_dir = cache_dir.unwrap_or_else(|| default_cache_dir(home));
        let config_dir = home.join(".config/ytmusicfs");
        std::fs::create_dir_all(&cache_dir)?;
        std::fs::create_dir_all(&config_dir)?;
        Ok(Self {
            mount_state_file: cache_dir.join("mount.json"),
            config_file: config_dir.join("config.json"),
            cache_dir,
        })
    }

    pub fn load(&self) -> Map<String, Value> {
        load(&self.config_file)
    }

    pub fn save(&self, values: &Map<String, Value>) -> io::Result<()> {
        save(&self.config_file, values)
    }

    pub fn load_mount(&self) -> Map<String, Value> {
        load(&self.mount_state_file)
    }

    pub fn save_mount(&self, mount_point: &Path, browser: &str) -> io::Result<()> {
        let mut values = Map::new();
        values.insert("mount_point".into(), mount_point.to_string_lossy().into());
        values.insert("browser".into(), browser.into());
        values.insert("pid".into(), std::process::id().into());
        save(&self.mount_state_file, &values)
    }

    /// Waits until no other program does this. This turn ends when the file is closed.
    pub fn take_turn(&self, what: &str) -> io::Result<File> {
        let file = self.config_file.with_file_name(format!("{what}.lock"));
        let file = File::create(file)?;
        file.lock()?;
        Ok(file)
    }

    /// Forgets the mount if it has this value, and not one that started since.
    pub fn clear_mount(&self, key: &str, value: &Value) {
        if self.load_mount().get(key) == Some(value) {
            // Already gone is what we want.
            let _removed = std::fs::remove_file(&self.mount_state_file);
        }
    }
}

/// A saved text setting, or `None` when it is missing or empty.
pub fn text(values: &Map<String, Value>, key: &str) -> Option<String> {
    let value = values.get(key)?.as_str()?;
    (!value.is_empty()).then(|| value.to_owned())
}

fn load(path: &Path) -> Map<String, Value> {
    let bytes = match std::fs::read(path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Map::new(),
        Err(error) => {
            warn!(
                "Ignoring unreadable config file {}: {error}",
                path.display()
            );
            return Map::new();
        }
    };
    serde_json::from_slice(&bytes).unwrap_or_else(|error| {
        warn!("Ignoring invalid config file {}: {error}", path.display());
        Map::new()
    })
}

fn save(path: &Path, values: &Map<String, Value>) -> io::Result<()> {
    let mut text = serde_json::to_string_pretty(values)?;
    text.push('\n');
    // Someone's settings can be a link to a file elsewhere, which should stay a link.
    let real = std::fs::canonicalize(path);
    write_atomically(real.as_deref().unwrap_or(path), text.as_bytes())
}

/// Replaces a file in one step, so a reader never sees half of it.
pub fn write_atomically(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let mut pending = path.as_os_str().to_owned();
    pending.push(".tmp");
    std::fs::write(&pending, bytes)?;
    std::fs::rename(&pending, path)
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use super::*;
    use crate::logging::tests::logged;
    use serde_json::json;

    #[test]
    fn a_link_to_the_settings_stays_a_link() {
        let home = tempfile::tempdir().unwrap();
        let config = Config::new(home.path(), None).unwrap();
        let real = home.path().join("dotfiles.json");
        std::fs::write(&real, "{}").unwrap();
        std::os::unix::fs::symlink(&real, &config.config_file).unwrap();
        let mut values = Map::new();
        values.insert(BROWSER.into(), "brave".into());
        config.save(&values).unwrap();
        assert!(config.config_file.is_symlink());
        assert_eq!(load(&real), values);
    }

    #[test]
    fn settings_round_trip_in_the_python_layout() {
        let home = tempfile::tempdir().unwrap();
        let config = Config::new(home.path(), None).unwrap();
        assert_eq!(config.cache_dir, home.path().join(".cache/ytmusicfs"));
        assert!(config.load().is_empty());

        let mut values = Map::new();
        values.insert(BROWSER.into(), json!("brave"));
        values.insert(MOUNT_POINT.into(), json!("/music"));
        config.save(&values).unwrap();
        assert_eq!(
            std::fs::read_to_string(home.path().join(".config/ytmusicfs/config.json")).unwrap(),
            "{\n  \"last_browser\": \"brave\",\n  \"last_mount_point\": \"/music\"\n}\n"
        );
        assert_eq!(text(&config.load(), BROWSER).as_deref(), Some("brave"));
    }

    #[test]
    fn text_ignores_missing_empty_and_other_types() {
        let values = json!({"empty": "", "number": 3});
        let values = values.as_object().unwrap();
        for key in ["missing", "empty", "number"] {
            assert_eq!(text(values, key), None);
        }
    }

    #[test]
    fn only_a_settings_file_that_exists_can_be_unreadable() {
        let folder = tempfile::tempdir().unwrap();
        let missing = folder.path().join("missing");
        assert!(logged(|| assert!(load(&missing).is_empty())).is_empty());
        let lines = logged(|| assert!(load(folder.path()).is_empty()));
        let expected = format!(
            "Ignoring unreadable config file {}: ",
            folder.path().display()
        );
        assert!(lines[0].starts_with(&expected), "{lines:?}");
    }

    #[test]
    fn unusable_files_count_as_empty() {
        let home = tempfile::tempdir().unwrap();
        let config = Config::new(home.path(), Some(home.path().join("cache"))).unwrap();
        for content in ["[1]", "{oops", ""] {
            std::fs::write(&config.config_file, content).unwrap();
            assert!(config.load().is_empty());
        }
        std::fs::remove_file(&config.config_file).unwrap();
        std::fs::create_dir(&config.config_file).unwrap();
        assert!(config.load().is_empty());
    }

    #[test]
    fn only_one_has_its_turn() {
        let home = tempfile::tempdir().unwrap();
        let config = Config::new(home.path(), None).unwrap();
        let first = config.take_turn("mount").unwrap();
        assert!(config.take_turn("service").is_ok());
        std::thread::scope(|scope| {
            let second = scope.spawn(|| config.take_turn("mount").is_ok());
            std::thread::sleep(std::time::Duration::from_millis(100));
            assert!(!second.is_finished());
            drop(first);
            assert!(second.join().unwrap());
        });
        let config_file = home.path().join("missing/config.json");
        let config = Config {
            config_file,
            ..config
        };
        assert!(config.take_turn("mount").is_err());
    }

    #[test]
    fn mount_state_is_saved_in_the_cache_dir_and_cleared() {
        let home = tempfile::tempdir().unwrap();
        let cache = home.path().join("other");
        let config = Config::new(home.path(), Some(cache.clone())).unwrap();
        config.save_mount(Path::new("/music"), "firefox").unwrap();
        assert!(cache.join("mount.json").exists());
        let state = config.load_mount();
        assert_eq!(state["mount_point"], "/music");
        assert_eq!(state["browser"], "firefox");
        assert_eq!(state["pid"], std::process::id());
        // Another process, or another mount.
        config.clear_mount("pid", &1.into());
        config.clear_mount("mount_point", &"/other".into());
        assert_eq!(config.load_mount(), state);
        config.clear_mount("mount_point", &"/music".into());
        assert!(config.load_mount().is_empty());
        config.clear_mount("mount_point", &"/music".into());
        assert!(!cache.join("mount.json").exists());
    }

    #[test]
    fn a_failed_write_leaves_the_old_file() {
        let folder = tempfile::tempdir().unwrap();
        let path = folder.path().join("file");
        std::fs::write(&path, "old").unwrap();
        std::fs::create_dir(folder.path().join("file.tmp")).unwrap();
        assert!(write_atomically(&path, b"new").is_err());
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "old");
    }

    #[test]
    fn the_log_file_does_not_follow_a_custom_cache_dir() {
        assert_eq!(
            log_file(Path::new("/home/me")),
            Path::new("/home/me/.cache/ytmusicfs/logs/ytmusicfs.log")
        );
    }
}
