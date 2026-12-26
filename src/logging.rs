//! Log output, with request credentials removed from every line.

use std::fs::{File, OpenOptions};
use std::io::{self, Write};
use std::path::Path;
use std::sync::{LazyLock, Mutex};

use log::{Level, LevelFilter, Log, Metadata, Record};
use regex::Regex;

use crate::util::lock;

/// What to look for, and what to leave in its place.
const SECRETS: [(&str, &str); 5] = [
    (
        r#"(?i)(?P<base>https?://[^\s?'"<>]+)\?[^\s'"<>]+"#,
        "${base}?<redacted>",
    ),
    (r"(?i)\S*ytmusicfs-\S*\.cookies", "<redacted-cookie-file>"),
    (
        r#"(?i)\b(?P<label>http_headers|headers|cookies)['"]?\s*[:=]\s*\{[^}\n]*\}"#,
        "${label}=<redacted>",
    ),
    (
        r"(?i)\bcookie(?:\s+header)?(?:\s+for\s+[^:\n]+)?\s*:\s*[^\n]+",
        "cookie: <redacted>",
    ),
    (
        concat!(
            r"(?i)\b(?P<label>authorization|proxy-authorization|set-cookie|cookiefile|",
            r"cookie_file|auth|access[_-]?token|refresh[_-]?token|id[_-]?token|",
            r"api[_-]?key|x-goog-api-key|x-youtube-identity-token|signature|sig)",
            r#"['"]?\s*[:=]\s*(?:'[^'\n]*'|"[^"\n]*"|[^,;\n}\]]+)"#,
        ),
        "${label}=<redacted>",
    ),
];

static RULES: LazyLock<Vec<(Regex, &str)>> = LazyLock::new(|| {
    SECRETS
        .into_iter()
        .filter_map(|(pattern, replacement)| Some((Regex::new(pattern).ok()?, replacement)))
        .collect()
});

static LOGGER: Logger = Logger {
    output: Mutex::new(Output {
        level: LevelFilter::Off,
        file: None,
        json: false,
    }),
};

struct Logger {
    output: Mutex<Output>,
}

struct Output {
    level: LevelFilter,
    file: Option<File>,
    /// Another program reads the output, so the lines go to the errors.
    json: bool,
}

/// Removes request and cookie secrets from text that will be shown or saved.
pub fn redact(text: &str) -> String {
    let mut text = text.to_owned();
    for (pattern, replacement) in RULES.iter() {
        text = pattern.replace_all(&text, *replacement).into_owned();
    }
    text
}

/// Sends log lines to the terminal and, when given, appends them to a file. They stay out of
/// output that is `json`.
pub fn init(debug: bool, file: Option<&Path>, json: bool) -> io::Result<()> {
    let file = match file {
        Some(path) => {
            path.parent().map_or(Ok(()), std::fs::create_dir_all)?;
            Some(OpenOptions::new().create(true).append(true).open(path)?)
        }
        None => None,
    };
    *lock(&LOGGER.output) = Output {
        level: if debug {
            LevelFilter::Debug
        } else {
            LevelFilter::Info
        },
        file,
        json,
    };
    // Fails when an earlier command in this process already installed it.
    let _installed = log::set_logger(&LOGGER);
    log::set_max_level(LevelFilter::Debug);
    Ok(())
}

impl Output {
    fn accepts(&self, metadata: &Metadata) -> bool {
        // Libraries log request details and unsupported calls; keep only their failures.
        let limit = if metadata.target().starts_with("ytmusicfs") {
            self.level
        } else {
            self.level.min(LevelFilter::Error)
        };
        metadata.level() <= limit
    }
}

fn level_name(level: Level) -> &'static str {
    match level {
        Level::Error => "ERROR",
        Level::Warn => "WARNING",
        Level::Info => "INFO",
        Level::Debug | Level::Trace => "DEBUG",
    }
}

impl Log for Logger {
    fn enabled(&self, metadata: &Metadata) -> bool {
        lock(&self.output).accepts(metadata)
    }

    fn log(&self, record: &Record) {
        #[cfg(test)]
        tests::remember(record);
        let mut output = lock(&self.output);
        if !output.accepts(record.metadata()) {
            return;
        }
        let line = format!(
            "{} - YTMusicFS - {} - {}\n",
            jiff::ZonedDateTime::now().strftime("%Y-%m-%d %H:%M:%S,%3f"),
            level_name(record.level()),
            redact(&record.args().to_string()),
        );
        // A full disk or a closed terminal must not stop the mount.
        let _written = if output.json {
            io::stderr().write_all(line.as_bytes())
        } else {
            io::stdout().write_all(line.as_bytes())
        };
        if let Some(file) = &mut output.file {
            let _written = file.write_all(line.as_bytes());
        }
    }

    fn flush(&self) {}
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
pub mod tests {
    use super::*;
    use std::cell::RefCell;

    thread_local! {
        static LINES: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) };
    }

    pub fn remember(record: &Record) {
        LINES.with_borrow_mut(|lines| lines.push(record.args().to_string()));
    }

    /// What an action logs in this thread.
    pub fn logged(action: impl FnOnce()) -> Vec<String> {
        let _installed = log::set_logger(&LOGGER);
        log::set_max_level(LevelFilter::Debug);
        LINES.take();
        action();
        LINES.take()
    }

    #[test]
    fn every_rule_compiles() {
        assert_eq!(RULES.len(), SECRETS.len());
    }

    #[test]
    fn redact_removes_each_kind_of_secret() {
        for (text, expected) in [
            (
                "GET https://r1.googlevideo.com/videoplayback?expire=1&sig=abc failed",
                "GET https://r1.googlevideo.com/videoplayback?<redacted> failed",
            ),
            (
                "open /tmp/x/ytmusicfs-brave-1.cookies: denied",
                "open <redacted-cookie-file>: denied",
            ),
            ("cookies={'SID': 'x'} end", "cookies=<redacted> end"),
            ("\"http_headers\": {\"a\": 1}", "\"http_headers=<redacted>"),
            ("Cookie: SID=x; HSID=y", "cookie: <redacted>"),
            ("cookie header for video: SID=x", "cookie: <redacted>"),
            (
                "Authorization: SAPISIDHASH 1_a; next",
                "Authorization=<redacted>; next",
            ),
            ("access_token='a b', ok", "access_token=<redacted>, ok"),
            ("nothing to hide", "nothing to hide"),
        ] {
            assert_eq!(redact(text), expected);
        }
    }

    #[test]
    fn redact_cleans_a_message_with_every_secret_at_once() {
        let text = "read: https://googlevideo.com/videoplayback?expire=123&sig=signed-url-secret; \
                    Authorization: Bearer header-auth-secret; Cookie: session=header-cookie-secret; \
                    cookies={'SID': 'cookie-map-secret'}";
        let clean = redact(text);
        assert!(!clean.contains("secret"), "{clean}");
        assert!(clean.starts_with("read: https://googlevideo.com/videoplayback?<redacted>"));
    }

    #[test]
    fn level_names_match_the_log_format() {
        let names: Vec<_> = Level::iter().map(level_name).collect();
        assert_eq!(names, ["ERROR", "WARNING", "INFO", "DEBUG", "DEBUG"]);
    }

    #[test]
    fn only_failures_of_other_libraries_are_logged() {
        let output = |level| Output {
            level,
            file: None,
            json: false,
        };
        let accepts = |level, record, target: &str| {
            output(level).accepts(&Metadata::builder().level(record).target(target).build())
        };
        assert!(accepts(LevelFilter::Info, Level::Info, "ytmusicfs::fs"));
        assert!(!accepts(LevelFilter::Info, Level::Debug, "ytmusicfs::fs"));
        assert!(accepts(LevelFilter::Debug, Level::Debug, "ytmusicfs"));
        assert!(!accepts(LevelFilter::Debug, Level::Warn, "fuser::reply"));
        assert!(accepts(LevelFilter::Debug, Level::Error, "fuser::reply"));
        assert!(!accepts(LevelFilter::Off, Level::Error, "fuser::reply"));
    }

    #[test]
    fn log_lines_reach_the_file_redacted_and_dated() {
        let folder = tempfile::tempdir().unwrap();
        let path = folder.path().join("logs/ytmusicfs.log");
        let logger = Logger {
            output: Mutex::new(Output {
                level: LevelFilter::Info,
                file: None,
                json: false,
            }),
        };
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        lock(&logger.output).file = Some(File::create(&path).unwrap());
        let write = |level, text: &str| {
            logger.log(
                &Record::builder()
                    .level(level)
                    .target("ytmusicfs")
                    .args(format_args!("{text}"))
                    .build(),
            );
        };
        write(Level::Warn, "sig=abc");
        write(Level::Debug, "hidden");
        logger.flush();
        let text = std::fs::read_to_string(&path).unwrap();
        let pattern = Regex::new(
            r"^\d{4}-\d\d-\d\d \d\d:\d\d:\d\d,\d{3} - YTMusicFS - WARNING - sig=<redacted>\n$",
        );
        assert!(pattern.unwrap().is_match(&text), "{text}");
        let metadata = |level| Metadata::builder().level(level).target("ytmusicfs").build();
        assert!(logger.enabled(&metadata(Level::Info)));
        assert!(!logger.enabled(&metadata(Level::Debug)));
    }
}
