//! The cache database.
//!
//! The file, table and key format are the ones the Python version wrote, so a saved library
//! survives an upgrade, and going back to that version keeps working too.

use std::path::Path;
use std::sync::Mutex;
use std::time::Duration;

use log::warn;
use md5::{Digest, Md5};
use rusqlite::{Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::util::{is_within, lock, unix_now};

/// Saved data older than this is fetched again.
pub const MAX_AGE_SECONDS: f64 = 30.0 * 24.0 * 3600.0;

const MAX_KEY_LENGTH: usize = 200;
/// The time of this row is when all others were deleted.
const CLEARED: &str = "cleared";

const SET: &str = "INSERT OR REPLACE INTO cache_entries (key, entry) VALUES (?1, ?2)";
const DELETE: &str = "DELETE FROM cache_entries WHERE key = ?1";

/// Rows the Python version derived from others. It rebuilds them when they are missing, but
/// would trust them after this version changed what they describe. It also saved sizes by file
/// name, which can come to mean another track; this version saves them by video ID.
const REMOVE_DERIVED_ROWS: &str = "
    DROP TABLE IF EXISTS hash_mappings;
    DROP TABLE IF EXISTS refresh_tracker;
    DELETE FROM cache_entries WHERE entry_type IS NOT NULL
        OR key GLOB 'valid_dir:*' OR key GLOB 'exact_path:*' OR key GLOB 'path_valid:*'
        OR key GLOB 'valid_files:*' OR key GLOB 'video_id:*' OR key GLOB 'duration:*'
        OR (key GLOB 'filesize:*' AND instr(entry, '\"path\":') = 0);
";

pub struct Store {
    connection: Mutex<Connection>,
}

#[derive(Serialize, Deserialize)]
struct Row<T> {
    data: T,
    time: f64,
    /// The key before it was shortened. Rows of the Python version have none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    source: Option<Source>,
}

/// What a saved value is about, because another one can get the same key: the playlist or album of
/// a list, or the format of an audio file with this size.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Source {
    pub id: String,
    /// When YouTube sent it. Later changes do not count.
    pub fetched: f64,
}

/// A saved value and when it was saved, in seconds since 1970.
#[derive(Debug, PartialEq)]
pub struct Saved {
    pub value: Value,
    pub time: f64,
    /// Earlier versions did not save it.
    pub source: Option<Source>,
}

impl Saved {
    pub fn is_old(&self) -> bool {
        !is_within(unix_now() - self.time, MAX_AGE_SECONDS)
    }
}

impl Store {
    pub fn open(path: &Path) -> rusqlite::Result<Self> {
        let connection = Connection::open(path)?;
        connection.busy_timeout(Duration::from_secs(5))?;
        connection.pragma_update(None, "journal_mode", "WAL")?;
        connection.pragma_update(None, "synchronous", "NORMAL")?;
        connection.execute_batch(
            "CREATE TABLE IF NOT EXISTS cache_entries (
                key TEXT PRIMARY KEY,
                entry TEXT,
                entry_type TEXT CHECK(entry_type IN ('file', 'directory')),
                metadata TEXT
            )",
        )?;
        connection.execute_batch(REMOVE_DERIVED_ROWS)?;
        Ok(Self {
            connection: Mutex::new(connection),
        })
    }

    /// Reads a value unless it is missing, too old, or another key's.
    pub fn get(&self, key: &str) -> Option<Saved> {
        self.get_old(key).filter(|saved| !saved.is_old())
    }

    /// Reads a value whatever its age.
    pub fn get_old(&self, key: &str) -> Option<Saved> {
        let entry = lock(&self.connection)
            .prepare_cached("SELECT entry FROM cache_entries WHERE key = ?1")
            .and_then(|mut query| query.query_row([short_key(key)], text).optional());
        read(or_warn(entry, "read")?)
            .filter(|(path, _)| path.as_ref().is_none_or(|path| path == key))
            .map(|(_, saved)| saved)
    }

    /// Reads every value whose key starts with `prefix`, with the rest of that key and whatever
    /// its age.
    /// Rows of the Python version give no key.
    pub fn scan(&self, prefix: &str) -> Vec<(Option<String>, Saved)> {
        let connection = lock(&self.connection);
        let entries = connection
            .prepare_cached("SELECT entry FROM cache_entries WHERE substr(key, 1, ?2) = ?1")
            .and_then(|mut query| {
                query
                    .query_map((prefix, prefix.chars().count() as i64), text)?
                    .collect::<rusqlite::Result<Vec<_>>>()
            });
        or_warn(entries, "read")
            .into_iter()
            .filter_map(read)
            .map(|(path, saved)| {
                let name = path.and_then(|path| Some(path.strip_prefix(prefix)?.to_owned()));
                (name, saved)
            })
            .collect()
    }

    pub fn set(&self, key: &str, value: impl Serialize) {
        self.set_from(key, value, None);
    }

    pub fn set_from(&self, key: &str, value: impl Serialize, source: Option<Source>) {
        let written = entry(key, value, source)
            .and_then(|entry| lock(&self.connection).execute(SET, [short_key(key), entry]));
        or_warn(written, "write");
    }

    /// Saves a value and deletes others at the same time, and returns whether that worked.
    pub fn replace(&self, key: &str, value: impl Serialize, others: &[String]) -> bool {
        let mut connection = lock(&self.connection);
        let written = entry(key, value, None).and_then(|entry| {
            let change = connection.transaction()?;
            for other in others {
                change.execute(DELETE, [short_key(other)])?;
            }
            change.execute(SET, [short_key(key), entry])?;
            change.commit()
        });
        let is_written = written.is_ok();
        or_warn(written, "write");
        is_written
    }

    /// Changes a value, unless someone has deleted it or saved one from another playlist.
    pub fn update(&self, key: &str, value: impl Serialize, source: Option<Source>) {
        let id = source.as_ref().map(|source| source.id.clone());
        let written = entry(key, value, source).and_then(|entry| {
            lock(&self.connection).execute(
                "UPDATE cache_entries SET entry = ?2
                    WHERE key = ?1 AND json_extract(entry, '$.source.id') IS ?3",
                (short_key(key), entry, id),
            )
        });
        or_warn(written, "write");
    }

    pub fn delete(&self, key: &str) {
        let deleted = lock(&self.connection).execute(DELETE, [short_key(key)]);
        or_warn(deleted, "write");
    }

    /// Deletes a number, unless someone has saved another one.
    pub fn delete_number(&self, key: &str, number: u64) {
        let deleted = lock(&self.connection).execute(
            &format!("{DELETE} AND json_extract(entry, '$.data') = ?2"),
            (short_key(key), number.cast_signed()),
        );
        or_warn(deleted, "write");
    }

    /// Deletes everything, and returns whether that worked. Whoever has the database open
    /// notices it.
    pub fn clear(&self) -> bool {
        let deleted = lock(&self.connection).execute("DELETE FROM cache_entries", []);
        let is_empty = deleted.is_ok();
        or_warn(deleted, "clear");
        self.mark_cleared();
        // Deleted rows stay in the file until then. It is empty without this too.
        let _smaller =
            lock(&self.connection).execute_batch("VACUUM; PRAGMA wal_checkpoint(TRUNCATE);");
        is_empty
    }

    /// Lets whoever has the database open look at the cache again.
    pub fn mark_cleared(&self) {
        self.set(CLEARED, true);
    }

    /// Changes when this process or another one deletes everything.
    pub fn cleared(&self) -> f64 {
        let cleared = || self.get_old(CLEARED).map(|saved| saved.time);
        cleared().unwrap_or_else(|| {
            // Earlier versions delete this too, and do not say when.
            self.mark_cleared();
            cleared().unwrap_or_default()
        })
    }
}

/// Counts the rows of each table that exists, without changing the file.
pub fn table_sizes(path: &Path) -> rusqlite::Result<Vec<(String, i64)>> {
    let connection = Connection::open(path)?;
    connection.busy_timeout(Duration::from_secs(5))?;
    let mut sizes = Vec::new();
    for table in ["cache_entries", "hash_mappings", "refresh_tracker"] {
        if connection.table_exists(None, table)? {
            let count =
                connection.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |row| {
                    row.get(0)
                })?;
            sizes.push((table.to_owned(), count));
        }
    }
    Ok(sizes)
}

/// The cache only saves time, so a failing disk is logged and otherwise ignored.
fn or_warn<T: Default>(result: rusqlite::Result<T>, action: &str) -> T {
    result.unwrap_or_else(|error| {
        warn!("Failed to {action} the cache database: {error}");
        T::default()
    })
}

/// The text of a row that is written now.
fn entry(key: &str, value: impl Serialize, source: Option<Source>) -> rusqlite::Result<String> {
    let row = Row {
        data: value,
        time: unix_now(),
        path: Some(key.to_owned()),
        source,
    };
    serde_json::to_string(&row)
        .map_err(|error| rusqlite::Error::ToSqlConversionFailure(error.into()))
}

fn text(row: &rusqlite::Row) -> rusqlite::Result<Option<String>> {
    row.get(0)
}

fn read(entry: Option<String>) -> Option<(Option<String>, Saved)> {
    let row: Row<Value> = serde_json::from_str(&entry?).ok()?;
    let saved = Saved {
        value: row.data,
        time: row.time,
        source: row.source,
    };
    Some((row.path, saved))
}

fn short_key(key: &str) -> String {
    let short = key.replace('/', "_").replace('\'', "''").replace(' ', "_");
    if short.chars().count() <= MAX_KEY_LENGTH {
        return short;
    }
    let start: String = short.chars().take(30).collect();
    let digest = Md5::digest(key.as_bytes());
    let digest: String = digest.iter().map(|byte| format!("{byte:02x}")).collect();
    format!("{start}_{digest}")
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
pub mod tests {
    use super::*;
    use proptest::prelude::*;
    use serde_json::json;

    pub const DAY: f64 = 86_400.0;

    /// Makes everything that is saved in a folder this old, in seconds.
    pub fn age(folder: &tempfile::TempDir, seconds: f64) {
        let database = Connection::open(folder.path().join("cache.db")).unwrap();
        let change = "UPDATE cache_entries
            SET entry = json_replace(entry, '$.time', ?1, '$.source.fetched', ?1)";
        assert!(database.execute(change, [unix_now() - seconds]).unwrap() > 0);
    }

    fn open() -> (tempfile::TempDir, Store) {
        let folder = tempfile::tempdir().unwrap();
        let store = Store::open(&folder.path().join("cache.db")).unwrap();
        (folder, store)
    }

    fn insert(store: &Store, key: &str, entry: &str, kind: Option<&str>) {
        lock(&store.connection)
            .execute(
                "INSERT INTO cache_entries (key, entry, entry_type) VALUES (?1, ?2, ?3)",
                (key, entry, kind),
            )
            .unwrap();
    }

    fn keys(store: &Store) -> Vec<String> {
        let connection = lock(&store.connection);
        let mut query = connection
            .prepare("SELECT key FROM cache_entries ORDER BY key")
            .unwrap();
        let rows = query.query_map([], |row| row.get(0)).unwrap();
        rows.map(Result::unwrap).collect()
    }

    #[test]
    fn values_survive_reopening() {
        let (folder, store) = open();
        store.set("/a_processed", json!([1, "ü"]));
        store.set("gone", 1);
        store.delete("gone");
        drop(store);
        let store = Store::open(&folder.path().join("cache.db")).unwrap();
        let saved = store.get("/a_processed").unwrap();
        assert_eq!(saved.value, json!([1, "ü"]));
        assert!((unix_now() - saved.time).abs() < 60.0);
        assert_eq!(store.get("gone"), None);
        // An earlier version says nothing when it deletes everything.
        let first = store.cleared();
        assert!((unix_now() - first).abs() < 60.);
        assert_eq!(store.cleared(), first);
        std::thread::sleep(Duration::from_millis(2));
        store.delete(CLEARED);
        let second = store.cleared();
        assert!(second > first);
        std::thread::sleep(Duration::from_millis(2));
        assert!(store.clear());
        assert_eq!(store.get("/a_processed"), None);
        let store = Store::open(&folder.path().join("cache.db")).unwrap();
        assert!(store.cleared() > second);
    }

    #[test]
    fn nothing_is_left_in_the_file_of_a_cleared_database() {
        let (folder, store) = open();
        let _other = Store::open(&folder.path().join("cache.db")).unwrap();
        for number in 0..100 {
            store.set(&format!("/{number}"), "a song title".repeat(100));
        }
        assert!(store.clear());
        for file in std::fs::read_dir(folder.path()).unwrap() {
            let data = std::fs::read(file.unwrap().path()).unwrap();
            assert!(data.len() < 40_000);
            assert!(!data.windows(12).any(|text| text == b"a song title"));
        }
    }

    #[test]
    fn only_a_saved_value_can_change() {
        let (_folder, store) = open();
        let value = || {
            let saved = store.get("/a b").unwrap();
            (saved.value, saved.source)
        };
        let source = |id: &str, fetched| {
            let id = id.to_owned();
            Some(Source { id, fetched })
        };
        let (me, you) = (source("me", 1.), source("you", 1.));
        store.update("/a b", 1, None);
        assert_eq!(store.get("/a b"), None);
        store.set("/a b", 1);
        store.update("/a b", 2, me.clone());
        assert_eq!(value(), (json!(1), None));
        store.update("/a b", 2, None);
        assert_eq!(value(), (json!(2), None));
        store.set_from("/a b", 3, me.clone());
        for other in [you, None] {
            store.update("/a b", 4, other);
            assert_eq!(value(), (json!(3), me.clone()));
        }
        let later = source("me", 2.);
        store.update("/a b", 5, later.clone());
        assert_eq!(value(), (json!(5), later));
    }

    #[test]
    fn keys_match_the_python_version() {
        assert_eq!(short_key("/playlists/It's me"), "_playlists_It''s_me");
        let long = format!("/playlists/It's {}_processed", "long ".repeat(60).trim());
        assert_eq!(
            short_key(&long),
            "_playlists_It''s_long_long_lon_e697c14d35a8d6bc174c69d8a73a04b3"
        );
        assert_eq!(short_key(&"é".repeat(200)), "é".repeat(200));
        assert_eq!(short_key(&"é".repeat(201)).chars().count(), 63);
    }

    #[test]
    fn keys_that_shorten_alike_do_not_share_a_value() {
        let (_folder, store) = open();
        store.set("/playlists/a b_processed", 1);
        assert_eq!(store.get("/playlists/a_b_processed"), None);
        assert_eq!(store.get("/playlists/a b_processed").unwrap().value, 1);
    }

    #[test]
    fn old_and_broken_rows_are_misses() {
        let (_folder, store) = open();
        let now = unix_now();
        insert(
            &store,
            "python",
            &format!("{{\"data\": 5, \"time\": {now}}}"),
            None,
        );
        let old = now - MAX_AGE_SECONDS - 1.0;
        insert(
            &store,
            "old",
            &format!("{{\"data\": 5, \"time\": {old}}}"),
            None,
        );
        insert(&store, "broken", "{", None);
        lock(&store.connection)
            .execute("INSERT INTO cache_entries (key) VALUES ('empty')", [])
            .unwrap();
        assert_eq!(store.get("python").unwrap().value, 5);
        for key in ["old", "broken", "empty"] {
            assert_eq!(store.get(key), None);
        }
        assert_eq!(store.get_old("old").unwrap().value, 5);
        let found = store.scan("o");
        assert!(found.len() == 1 && found[0].1.is_old());
        assert!(!store.get("python").unwrap().is_old());
    }

    #[test]
    fn scan_returns_names_and_values_under_a_prefix() {
        let (_folder, store) = open();
        store.set("filesize:abc", 10);
        store.set("filesizes", 11);
        let entry = format!("{{\"data\": 12, \"time\": {}}}", unix_now());
        insert(&store, "filesize:python", &entry, None);
        let found = store.scan("filesize:").into_iter();
        let mut found: Vec<_> = found.map(|(name, saved)| (name, saved.value)).collect();
        found.sort_by_key(|(name, _)| name.clone());
        assert_eq!(
            found,
            [(None, json!(12)), (Some("abc".to_owned()), json!(10))]
        );
    }

    #[test]
    fn only_the_known_number_is_deleted() {
        let (_folder, store) = open();
        store.set("filesize:a b", 10);
        store.set("filesize:c", 10);
        store.delete_number("filesize:a b", 9);
        assert_eq!(store.get("filesize:a b").unwrap().value, 10);
        store.delete_number("filesize:a b", 10);
        assert_eq!(store.get("filesize:a b"), None);
        assert!(store.get("filesize:c").is_some());
    }

    #[test]
    fn opening_removes_what_the_python_version_derived() {
        let (folder, store) = open();
        for key in [
            "valid_dir:_a",
            "exact_path:_a",
            "path_valid:_a",
            "valid_files:_a",
            "video_id:_a",
            "duration:abc",
            "filesize:_liked_songs_A_-_B.m4a",
        ] {
            insert(&store, key, "{}", None);
        }
        insert(&store, "_a_listing_with_attrs", "{}", Some("directory"));
        for key in ["_a_processed", "unavailable:abc"] {
            insert(&store, key, "{}", None);
        }
        store.set("filesize:abcdefghijk", 5);
        lock(&store.connection)
            .execute_batch("CREATE TABLE hash_mappings (a); CREATE TABLE refresh_tracker (a);")
            .unwrap();
        drop(store);
        let path = folder.path().join("cache.db");
        assert_eq!(table_sizes(&path).unwrap().len(), 3);
        let store = Store::open(&path).unwrap();
        assert_eq!(
            keys(&store),
            ["_a_processed", "filesize:abcdefghijk", "unavailable:abc"]
        );
        assert_eq!(
            table_sizes(&path).unwrap(),
            [("cache_entries".to_owned(), 3)]
        );
    }

    #[test]
    fn a_broken_database_is_a_miss_and_not_a_crash() {
        let (folder, store) = open();
        lock(&store.connection)
            .execute_batch("DROP TABLE cache_entries")
            .unwrap();
        store.set("a", 1);
        assert!(!store.replace("a", 1, &[]));
        store.delete("a");
        assert!(!store.clear());
        assert_eq!(store.cleared(), 0.);
        assert_eq!(store.get("a"), None);
        assert!(store.scan("a").is_empty());
        std::fs::write(folder.path().join("text"), "not a database file, just text").unwrap();
        assert!(Store::open(&folder.path().join("text")).is_err());
        assert!(table_sizes(&folder.path().join("text")).is_err());
    }

    #[test]
    fn a_value_without_a_json_form_is_not_saved() {
        let (_folder, store) = open();
        store.set("a", std::collections::HashMap::from([((1, 2), 3)]));
        assert_eq!(store.get("a"), None);
    }

    proptest! {
        #[test]
        fn short_keys_stay_short(key in "[ -~é/' ]{0,300}") {
            let short = short_key(&key);
            prop_assert!(short.chars().count() <= MAX_KEY_LENGTH);
            prop_assert!(!short.contains([' ', '/']));
        }

        /// Whoever reads one compares it with the one in memory.
        #[test]
        fn times_stay_exact(fetched in 1.7e9..2e9) {
            let source = Some(Source { id: "a".into(), fetched });
            let (_, saved) = read(entry("a", 1, source.clone()).ok()).unwrap();
            prop_assert_eq!(saved.source, source);
        }
    }
}
