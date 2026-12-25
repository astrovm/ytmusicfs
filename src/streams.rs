//! Stream URLs, found once per track and shared by everyone who reads it.

use std::collections::HashMap;
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::time::{Duration, Instant};

use log::warn;

use crate::stats::Stats;
use crate::tasks::{Pool, Tasks};
use crate::util::{is_within, lock};
use crate::ytdlp::{Stream, StreamError, YtDlp};

/// URLs work for about six hours.
const MAX_AGE: Duration = Duration::from_secs(3600);

type Outcome = Result<Arc<Stream>, StreamError>;

/// A search that is running or done. Everyone who wants the track waits for the same one.
#[derive(Default)]
struct Search {
    outcome: Mutex<Option<Outcome>>,
    done: Condvar,
}

struct Known {
    since: Instant,
    search: Arc<Search>,
}

pub struct Streams {
    ytdlp: Arc<YtDlp>,
    tasks: Arc<Tasks>,
    stats: Arc<Stats>,
    /// How long a read waits. The search itself continues, for the next one.
    patience: Duration,
    known: Arc<Mutex<HashMap<String, Known>>>,
}

impl Streams {
    pub fn new(
        ytdlp: Arc<YtDlp>,
        tasks: Arc<Tasks>,
        stats: Arc<Stats>,
        patience: Duration,
    ) -> Self {
        Self {
            ytdlp,
            tasks,
            stats,
            patience,
            known: Arc::default(),
        }
    }

    pub fn get(&self, id: &str) -> Outcome {
        let search = self.search(id);
        let outcome = lock(&search.outcome);
        let (outcome, _) = search
            .done
            .wait_timeout_while(outcome, self.patience, |outcome| outcome.is_none())
            .unwrap_or_else(PoisonError::into_inner);
        let late = || Err(StreamError::Failed("Timed out finding the stream".into()));
        outcome.clone().unwrap_or_else(late)
    }

    fn search(&self, id: &str) -> Arc<Search> {
        let mut known = lock(&self.known);
        if let Some(found) = known.get(id)
            && is_within(found.since.elapsed(), MAX_AGE)
        {
            self.stats.count("stream_info_cache_hits");
            return Arc::clone(&found.search);
        }
        let search = Arc::new(Search::default());
        known.insert(
            id.to_owned(),
            Known {
                since: Instant::now(),
                search: Arc::clone(&search),
            },
        );
        drop(known);
        self.stats.count("stream_extractions");
        let job = Job {
            id: id.to_owned(),
            search: Arc::clone(&search),
            known: Arc::clone(&self.known),
        };
        let ytdlp = Arc::clone(&self.ytdlp);
        self.tasks.spawn(Pool::Extraction, move || {
            let outcome = ytdlp.stream(&job.id);
            job.finish(outcome.map(Arc::new));
        });
        search
    }

    /// Drops what is known, so that the next one who wants the track asks again.
    pub fn forget(&self, id: &str) {
        lock(&self.known).remove(id);
    }

    /// Drops a URL that stopped working, unless someone else noticed first and has a new one.
    pub fn expire(&self, id: &str, stream: &Arc<Stream>) {
        let mut known = lock(&self.known);
        let is_known = known.get(id).is_some_and(|known| {
            let outcome = lock(&known.search.outcome);
            matches!(&*outcome, Some(Ok(found)) if Arc::ptr_eq(found, stream))
        });
        if is_known {
            known.remove(id);
        }
    }
}

/// Delivers the outcome, also when the task is dropped before it ran.
struct Job {
    id: String,
    search: Arc<Search>,
    known: Arc<Mutex<HashMap<String, Known>>>,
}

impl Job {
    fn finish(&self, outcome: Outcome) {
        if let Err(error) = &outcome {
            warn!("No stream for {}: {error}", self.id);
            // The next read starts a new search, unless there is one already.
            let mut known = lock(&self.known);
            let current = known.get(&self.id);
            if current.is_some_and(|known| Arc::ptr_eq(&known.search, &self.search)) {
                known.remove(&self.id);
            }
        }
        *lock(&self.search.outcome) = Some(outcome);
        self.search.done.notify_all();
    }
}

impl Drop for Job {
    fn drop(&mut self) {
        if lock(&self.search.outcome).is_none() {
            self.finish(Err(StreamError::Failed("Shutting down".into())));
        }
    }
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use super::*;
    use fake_youtube::{YouTube, eventually};

    const LONG: Duration = Duration::from_secs(20);

    fn start(youtube: &YouTube, patience: Duration) -> Streams {
        let ytdlp = YtDlp::new(youtube.ytdlp(), "brave").unwrap();
        Streams::new(Arc::new(ytdlp), Arc::default(), Arc::default(), patience)
    }

    #[test]
    fn a_stream_is_found_once_and_shared() {
        let youtube = YouTube::new();
        youtube.set_track("a", "141", b"");
        let streams = start(&youtube, LONG);
        let first = streams.get("a").unwrap();
        assert_eq!(first.format, "141");
        assert!(Arc::ptr_eq(&first, &streams.get("a").unwrap()));
        assert_eq!(youtube.calls_about("a"), 1);
        assert_eq!(streams.stats.get("stream_extractions"), 1);
        assert_eq!(streams.stats.get("stream_info_cache_hits"), 1);
    }

    #[test]
    fn a_url_is_found_again_when_it_is_old_or_stopped_working() {
        let youtube = YouTube::new();
        youtube.set_track("a", "141", b"");
        let streams = start(&youtube, LONG);
        let age = |by: Duration| {
            let mut known = lock(&streams.known);
            let since = &mut known.get_mut("a").unwrap().since;
            *since = since.checked_sub(by).unwrap();
        };
        streams.get("a").unwrap();
        age(MAX_AGE - Duration::from_secs(60));
        streams.get("a").unwrap();
        assert_eq!(youtube.calls_about("a"), 1);
        age(Duration::from_secs(60));
        streams.get("a").unwrap();
        assert_eq!(youtube.calls_about("a"), 2);
        streams.forget("a");
        let old = streams.get("a").unwrap();
        assert_eq!(youtube.calls_about("a"), 3);
        streams.expire("a", &old);
        let new = streams.get("a").unwrap();
        assert_eq!(youtube.calls_about("a"), 4);
        // Someone who used the old one too comes later.
        streams.expire("a", &old);
        assert!(Arc::ptr_eq(&new, &streams.get("a").unwrap()));
    }

    #[test]
    fn a_failure_is_not_remembered() {
        let youtube = YouTube::new();
        let streams = start(&youtube, LONG);
        assert!(matches!(streams.get("a"), Err(StreamError::Unavailable(_))));
        youtube.set_track("a", "141", b"");
        assert!(streams.get("a").is_ok());
    }

    #[test]
    fn a_search_continues_after_the_reader_gave_up() {
        let youtube = YouTube::new();
        youtube.set_ytdlp("a", &["HANG".into(), youtube.stream("a", "141")]);
        let streams = start(&youtube, Duration::from_millis(50));
        let late = StreamError::Failed("Timed out finding the stream".into());
        assert_eq!(streams.get("a"), Err(late.clone()));
        // The same search is still running.
        assert_eq!(streams.get("a"), Err(late));
        assert_eq!(streams.stats.get("stream_extractions"), 1);
        streams.ytdlp.close();
        eventually("the end of the search", || lock(&streams.known).is_empty());
    }

    #[test]
    fn a_failure_leaves_a_newer_search_alone() {
        let youtube = YouTube::new();
        youtube.set_ytdlp("a", &["HANG".into(), youtube.stream("a", "141")]);
        let streams = start(&youtube, LONG);
        let first = streams.search("a");
        eventually("the first search", || youtube.calls_about("a") == 1);
        streams.forget("a");
        assert!(streams.get("a").is_ok());
        streams.ytdlp.close();
        eventually("the end of the first search", || {
            lock(&first.outcome).is_some()
        });
        assert!(lock(&first.outcome).as_ref().unwrap().is_err());
        assert!(streams.get("a").is_ok());
        assert_eq!(youtube.calls_about("a"), 2);
    }

    #[test]
    fn a_dropped_search_answers_right_away() {
        let youtube = YouTube::new();
        let streams = start(&youtube, LONG);
        assert!(streams.tasks.stop(LONG));
        let start = Instant::now();
        let error = StreamError::Failed("Shutting down".into());
        assert_eq!(streams.get("a"), Err(error));
        assert!(start.elapsed() < LONG);
        assert!(lock(&streams.known).is_empty());
    }
}
