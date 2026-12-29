//! The pictures of a song, for the window that plays it. Nothing of them stays on the disk.

use std::sync::{Arc, Mutex};

use anyhow::{Result, anyhow, ensure};

use crate::audio::{AudioCache, FetchError};
use crate::util::lock;
use crate::ytdlp::{NO_FORMAT, Stream, StreamError, YtDlp};

/// A video that someone watches.
pub struct Video {
    id: String,
    ytdlp: Arc<YtDlp>,
    audio: Arc<AudioCache>,
    stream: Mutex<Arc<Stream>>,
}

impl Video {
    pub fn open(id: String, ytdlp: Arc<YtDlp>, audio: Arc<AudioCache>) -> Result<Self> {
        let stream = Mutex::new(find(&ytdlp, &id)?);
        Ok(Self {
            id,
            ytdlp,
            audio,
            stream,
        })
    }

    /// Reads a part of it. The number is the size of all of it, if the server says it.
    pub fn read(&self, offset: u64, size: usize) -> Result<(Vec<u8>, Option<u64>)> {
        // Whoever writes to the command can send anything.
        let size = (size as u64).min(u64::MAX - offset);
        if size == 0 {
            return Ok((Vec::new(), None));
        }
        let mut stream = Arc::clone(&lock(&self.stream));
        let read = |stream: &Stream| self.audio.fetch_video(&self.id, stream, offset, size);
        let mut part = read(&stream);
        if matches!(part, Err(FetchError::Expired)) {
            stream = self.renew(&stream)?;
            part = read(&stream);
        }
        part.map_err(|error| anyhow!("YouTube did not send this video: {error}"))
    }

    /// Finds the address again, unless someone else has done it since.
    fn renew(&self, old: &Arc<Stream>) -> Result<Arc<Stream>> {
        let mut stream = lock(&self.stream);
        if Arc::ptr_eq(&stream, old) {
            let new = find(&self.ytdlp, &self.id)?;
            // Whoever reads this knows where each part of the old file is.
            ensure!(
                new.format == stream.format,
                "YouTube has another file for this video now"
            );
            *stream = new;
        }
        Ok(Arc::clone(&stream))
    }
}

fn find(ytdlp: &YtDlp, id: &str) -> Result<Arc<Stream>> {
    let stream = ytdlp.video(id);
    let stream = stream.map_err(|error| match error {
        StreamError::Failed(reason) if reason.contains(NO_FORMAT) => {
            anyhow!("YouTube has no pictures for this that the player can show")
        }
        error => anyhow!("YouTube has no pictures for this: {error}"),
    })?;
    Ok(Arc::new(stream))
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use super::*;
    use crate::fs::tests::{quick, setup};

    /// Two parts can find out at the same time that the address is too old.
    #[test]
    fn a_new_address_is_for_everyone() {
        let setup = setup(quick());
        setup.youtube.set_track("v1", "397", b"pictures");
        let video = setup.core.open_video("v1".into()).unwrap();
        let old = Arc::clone(&lock(&video.stream));
        let new = video.renew(&old).unwrap();
        assert!(!Arc::ptr_eq(&new, &old));
        assert!(Arc::ptr_eq(&video.renew(&old).unwrap(), &new));
        assert_eq!(setup.youtube.calls_about("v1"), 2);
        // The parts of another file are in other places.
        setup.youtube.set_track("v1", "396", b"pictures");
        for _ in 0..2 {
            let error = video.renew(&new).err().unwrap().to_string();
            assert_eq!(error, "YouTube has another file for this video now");
        }
        assert!(Arc::ptr_eq(&lock(&video.stream), &new));
    }

    #[test]
    fn pictures_that_nobody_can_show_are_no_mystery() {
        let setup = setup(quick());
        for (answer, expected) in [
            (
                "ERROR: [youtube] v1: Requested format is not available. Use --list-formats",
                "YouTube has no pictures for this that the player can show",
            ),
            (
                "ERROR: Offline",
                "YouTube has no pictures for this: Offline",
            ),
        ] {
            setup.youtube.set_ytdlp("v1", &[answer.into()]);
            let error = setup.core.open_video("v1".into()).err().unwrap();
            assert_eq!(error.to_string(), expected);
        }
    }
}
