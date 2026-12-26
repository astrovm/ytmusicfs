//! Skins of the [Winamp Skin Museum](https://skins.webamp.org).
//!
//! They belong to the people who made them, so this program does not come with them: everyone
//! gets their own copy from the museum.

use std::io::Read;
use std::path::Path;

use anyhow::{Context, Result, bail};
use tempfile::NamedTempFile;

use crate::tools::{http, save};

pub const MUSEUM: &str = "https://r2.webampskins.org";

/// No classic skin is nearly as large as this.
const LARGEST: u64 = 4 * 1024 * 1024;

/// Downloads a skin, which must have this SHA-256 checksum. It never replaces a file.
pub fn download(museum: &str, id: &str, checksum: &str, file: &Path) -> Result<()> {
    let folder = file.parent().context("There is no place for it")?;
    std::fs::create_dir_all(folder)
        .with_context(|| format!("Failed to create {}", folder.display()))?;
    let mut new = NamedTempFile::new_in(folder)?;
    let answer = http().get(format!("{museum}/skins/{id}.wsz")).call()?;
    let mut bytes = answer.into_body().into_reader().take(LARGEST);
    if save(&mut bytes, &mut new, &|| true)? != checksum {
        bail!("The museum sent another file");
    }
    new.as_file().sync_all()?;
    new.persist_noclobber(file)?;
    Ok(())
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use super::*;
    use crate::tools::tests::sha256;
    use fake_youtube::{Answer, YouTube};

    #[test]
    fn a_skin_is_downloaded_whole_or_not_at_all() {
        let museum = YouTube::new();
        let folder = tempfile::tempdir().unwrap();
        let file = folder.path().join("new/skins/One.wsz");
        let get = |checksum: &str| {
            let result = download(&museum.origin, "0a1b", checksum, &file);
            result.map_err(|error| format!("{error:#}"))
        };
        let skin = b"a skin".to_vec();
        let set = |answer| museum.set_answers("/skins/0a1b.wsz", vec![answer]);

        set(Answer::WholeAudio(skin.clone()));
        assert_eq!(get(&sha256(&skin)), Ok(()));
        assert_eq!(std::fs::read(&file).unwrap(), skin);

        let other = Err("The museum sent another file".to_owned());
        assert_eq!(get(&sha256(b"another skin")), other);
        // The rest of a file that is too large is not even read.
        assert_eq!(LARGEST, 4_194_304);
        let large = vec![7; usize::try_from(LARGEST).unwrap() + 1];
        set(Answer::WholeAudio(large.clone()));
        assert_eq!(get(&sha256(&large)), other);
        set(Answer::Error(404, "no".into()));
        assert_eq!(get(&sha256(&skin)), Err("http status: 404".into()));
        assert_eq!(std::fs::read(&file).unwrap(), skin);

        // The largest one that can be read whole. Someone else can have made the file meanwhile.
        set(Answer::WholeAudio(large[1..].to_vec()));
        let checksum = sha256(&large[1..]);
        assert!(get(&checksum).unwrap_err().contains("File exists"));
        assert_eq!(std::fs::read(&file).unwrap(), skin);
        let files = std::fs::read_dir(file.parent().unwrap()).unwrap();
        assert_eq!(files.count(), 1);
        std::fs::remove_file(&file).unwrap();
        assert_eq!(get(&checksum), Ok(()));
    }

    #[test]
    fn a_skin_needs_a_place() {
        let get = |file: &Path| {
            let error = download("http://127.0.0.1:1", "0a1b", "", file).unwrap_err();
            format!("{error:#}")
        };
        assert_eq!(get(Path::new("/")), "There is no place for it");
        let error = get(Path::new("/proc/no/One.wsz"));
        assert!(error.starts_with("Failed to create /proc/no: "), "{error}");
    }
}
