//! Our own copies of `yt-dlp` and Deno, for people who do not want to install and update them.

use std::ffi::{OsStr, OsString};
use std::fs::File;
use std::io::{self, Read, Seek, Write};
use std::os::unix::fs::{PermissionsExt, symlink};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, SystemTime};

use anyhow::{Context, Result, bail};
use sha2::{Digest, Sha256};
use tempfile::{NamedTempFile, TempPath};

use crate::system::Platform;
use crate::util::is_within;

pub const ORIGIN: &str = "https://github.com";

const HOMEBREW: &str = "/opt/homebrew/bin:/usr/local/bin";
const CHECKED: &str = "checked";
/// Of a SHA-256 checksum as text.
const CHECKSUM_LENGTH: usize = 64;
/// A list of checksums, which is text of a few lines.
const LIST_LIMIT: u64 = 1024 * 1024;
/// How long after its last use a file that nobody needs any more is deleted.
const LEFTOVER: Duration = Duration::from_secs(24 * 60 * 60);
/// How often to try a program that is busy because another process is just being started. That
/// takes 10 milliseconds each time.
const BUSY_RETRIES: usize = 200;

/// A program and the file of its newest release that has it.
struct Tool {
    name: &'static str,
    project: &'static str,
    file: &'static str,
    /// Another file of the release, with the checksum of `file`.
    checksums: &'static str,
}

fn tools(platform: Platform, arch: &str) -> Option<[Tool; 2]> {
    let (ytdlp, deno, deno_checksums) = match (platform, arch) {
        (Platform::Linux, "x86_64") => (
            "yt-dlp_linux",
            "deno-x86_64-unknown-linux-gnu.zip",
            "deno-x86_64-unknown-linux-gnu.zip.sha256sum",
        ),
        (Platform::Linux, "aarch64") => (
            "yt-dlp_linux_aarch64",
            "deno-aarch64-unknown-linux-gnu.zip",
            "deno-aarch64-unknown-linux-gnu.zip.sha256sum",
        ),
        // The same file for both processors.
        (Platform::Mac, "x86_64") => (
            "yt-dlp_macos",
            "deno-x86_64-apple-darwin.zip",
            "deno-x86_64-apple-darwin.zip.sha256sum",
        ),
        (Platform::Mac, "aarch64") => (
            "yt-dlp_macos",
            "deno-aarch64-apple-darwin.zip",
            "deno-aarch64-apple-darwin.zip.sha256sum",
        ),
        _ => return None,
    };
    Some([
        Tool {
            name: "yt-dlp",
            project: "yt-dlp/yt-dlp",
            file: ytdlp,
            checksums: "SHA2-256SUMS",
        },
        Tool {
            name: "deno",
            project: "denoland/deno",
            file: deno,
            checksums: deno_checksums,
        },
    ])
}

/// The folder with our copies, and where new ones come from.
///
/// Each version has a file of its own, and the name of the program is a link to the current one:
/// `yt-dlp` reads its own file again while it runs, so that file must not change.
#[derive(Clone, Debug)]
pub struct Tools {
    pub folder: PathBuf,
    origin: String,
    platform: Platform,
    arch: &'static str,
}

impl Tools {
    /// `origin` is [`ORIGIN`], or a stand-in for tests.
    pub fn new(home: &Path, origin: &str) -> Self {
        Self {
            folder: home.join(".local/share/ytmusicfs/bin"),
            origin: origin.to_owned(),
            platform: Platform::HERE,
            arch: std::env::consts::ARCH,
        }
    }

    /// The folders of `PATH` after ours, so that our copies are used once they exist.
    ///
    /// Programs that someone opens from the Dock of a Mac do not get the folders of Homebrew.
    pub fn path(&self) -> OsString {
        let homebrew = (self.platform == Platform::Mac).then(|| HOMEBREW.into());
        let own = Some(self.folder.clone().into());
        let folders = [own, std::env::var_os("PATH"), homebrew];
        let folders: Vec<OsString> = folders.into_iter().flatten().collect();
        folders.join(OsStr::new(":"))
    }

    /// Whether a program is one of our copies.
    pub fn has(&self, program: &Path) -> bool {
        program.starts_with(&self.folder)
    }

    /// Whether nobody looked for new versions for this long.
    pub fn is_outdated(&self, limit: Duration) -> bool {
        let checked = std::fs::metadata(self.checked()).and_then(|file| file.modified());
        let age = checked.ok().and_then(|time| time.elapsed().ok());
        !age.is_some_and(|age| is_within(age, limit))
    }

    /// Written when everything is new, and when a download does not work here: another try would
    /// download all of it again.
    fn checked(&self) -> PathBuf {
        self.folder.join(CHECKED)
    }

    /// Downloads what is missing or old, and tells `report` about it. Stops early, with an
    /// error, once `wanted` is false.
    pub fn update(&self, wanted: &dyn Fn() -> bool, report: &mut dyn FnMut(String)) -> Result<()> {
        let tools = tools(self.platform, self.arch)
            .with_context(|| format!("There is no yt-dlp for this computer ({})", self.arch))?;
        std::fs::create_dir_all(&self.folder)
            .with_context(|| format!("Failed to create {}", self.folder.display()))?;
        self.delete_leftovers(&tools);
        for tool in &tools {
            self.update_one(tool, wanted, report)
                .with_context(|| format!("Failed to download {}", tool.name))?;
        }
        std::fs::write(self.checked(), "")?;
        Ok(())
    }

    fn update_one(
        &self,
        tool: &Tool,
        wanted: &dyn Fn() -> bool,
        report: &mut dyn FnMut(String),
    ) -> Result<()> {
        let mut list = self.get(tool, tool.checksums)?;
        let list = list.body_mut().with_config().limit(LIST_LIMIT);
        let list = list.read_to_string()?;
        let expected = checksum(&list, tool.file).context("The release has no checksum for it")?;
        let (link, current) = self.places(tool, expected);
        if link.exists() && std::fs::read_link(&link).is_ok_and(|file| file == current) {
            report(format!("{} is up to date", tool.name));
            return Ok(());
        }
        let response = self.get(tool, tool.file)?;
        let megabytes = response.body().content_length().unwrap_or(0) / 1_000_000;
        report(format!("Downloading {} ({megabytes} MB)", tool.name));
        let mut file = NamedTempFile::new_in(&self.folder)?;
        let actual = save(&mut response.into_body().into_reader(), &mut file, wanted)?;
        let installed = self.install(tool, file, &actual, expected);
        if installed.is_err() {
            std::fs::write(self.checked(), "")?;
        }
        report(format!("Installed {} {}", tool.name, installed?));
        Ok(())
    }

    /// Checks a download and makes it the current version. Returns what it calls itself.
    fn install(
        &self,
        tool: &Tool,
        mut file: NamedTempFile,
        actual: &str,
        expected: &str,
    ) -> Result<String> {
        if actual != expected {
            bail!("The file is damaged. Try again");
        }
        if tool.file.ends_with(".zip") {
            file = self.unpack(file, tool.name)?;
        }
        let pending = file.into_temp_path();
        std::fs::set_permissions(&pending, PermissionsExt::from_mode(0o755))?;
        // One that does not work here must not replace one that does.
        let version = version(&pending, BUSY_RETRIES)?;
        let (link, current) = self.places(tool, expected);
        let previous = std::fs::read_link(&link);
        pending.persist(self.folder.join(&current))?;
        // Something can still run the previous one for a while.
        let _missing = previous
            .and_then(|file| File::open(self.folder.join(file)))
            .and_then(|file| file.set_modified(SystemTime::now()));
        let new = tempfile::Builder::new().make_in(&self.folder, |path| symlink(&current, path))?;
        new.into_temp_path().persist(&link)?;
        Ok(version)
    }

    /// The link to a program, and the file it leads to when the download had this checksum. That
    /// is not always the checksum of the program itself.
    fn places(&self, tool: &Tool, checksum: &str) -> (PathBuf, PathBuf) {
        let file = format!("{}-{checksum}", tool.name);
        (self.folder.join(tool.name), file.into())
    }

    /// Deletes replaced versions, and downloads that were interrupted. Another update can do the
    /// same right now, so what is already gone is no problem.
    fn delete_leftovers(&self, tools: &[Tool]) {
        let links = tools.iter().map(|tool| self.folder.join(tool.name));
        let current: Vec<_> = links.flat_map(std::fs::read_link).collect();
        let files = std::fs::read_dir(&self.folder).into_iter().flatten();
        for file in files.flatten() {
            let name = file.file_name().to_string_lossy().into_owned();
            // People can put other things here, such as `yt-dlp-plugins`.
            let is_ours = name.starts_with(".tmp")
                || tools.iter().any(|tool| {
                    let rest = name.strip_prefix(tool.name);
                    let checksum = rest.and_then(|rest| rest.strip_prefix('-'));
                    checksum.is_some_and(|checksum| checksum.len() == CHECKSUM_LENGTH)
                });
            let changed = file.metadata().and_then(|file| file.modified());
            let age = changed.map(|time| time.elapsed().unwrap_or_default());
            let is_old = age.is_ok_and(|age| !is_within(age, LEFTOVER));
            if is_ours && is_old && !current.contains(&name.into()) {
                // It leaves folders alone.
                let _gone = std::fs::remove_file(file.path());
            }
        }
    }

    fn get(&self, tool: &Tool, file: &str) -> Result<ureq::http::Response<ureq::Body>> {
        let (origin, project) = (&self.origin, tool.project);
        let url = format!("{origin}/{project}/releases/latest/download/{file}");
        Ok(http().get(url).call()?)
    }

    fn unpack(&self, mut archive: NamedTempFile, name: &str) -> Result<NamedTempFile> {
        archive.rewind()?;
        let mut archive = zip::ZipArchive::new(archive)?;
        let mut file = NamedTempFile::new_in(&self.folder)?;
        io::copy(&mut archive.by_name(name)?, &mut file)?;
        Ok(file)
    }
}

/// Asks for files that are the same for everyone.
pub fn http() -> ureq::Agent {
    let timeout = Some(Duration::from_secs(30));
    ureq::Agent::config_builder()
        .accept_encoding("identity")
        .timeout_connect(timeout)
        .timeout_recv_response(timeout)
        .timeout_per_read(timeout)
        .build()
        .into()
}

/// The checksum of a file in a list with lines such as `57fb976d...  yt-dlp_linux`.
fn checksum<'a>(list: &'a str, file: &str) -> Option<&'a str> {
    let mut lines = list.lines().filter_map(|line| line.split_once("  "));
    let (checksum, _) = lines.find(|(_, name)| *name == file)?;
    Some(checksum)
}

/// Copies everything and returns its checksum. Stops early, with an error, once `wanted` is false.
pub fn save(from: &mut dyn Read, to: &mut dyn Write, wanted: &dyn Fn() -> bool) -> Result<String> {
    let mut checksum = Sha256::new();
    let mut buffer = vec![0; 256 * 1024];
    loop {
        if !wanted() {
            bail!("Shutting down");
        }
        let count = from.read(&mut buffer)?;
        if count == 0 {
            break;
        }
        checksum.update(&buffer[..count]);
        to.write_all(&buffer[..count])?;
    }
    let bytes = checksum.finalize();
    Ok(bytes.iter().map(|byte| format!("{byte:02x}")).collect())
}

/// Asks a program for its version, which also shows that it works on this computer.
fn version(program: &TempPath, retries: usize) -> Result<String> {
    let mut command = Command::new(program);
    command.arg("--version").stdin(Stdio::null());
    let mut output = command.output();
    for _ in 0..retries {
        // A process that another thread is just starting still has our file open.
        let is_busy = |error: &io::Error| error.kind() == io::ErrorKind::ExecutableFileBusy;
        if !output.as_ref().is_err_and(is_busy) {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
        output = command.output();
    }
    let output = output.context("It does not run on this computer")?;
    if !output.status.success() {
        bail!("It does not run on this computer ({})", output.status);
    }
    let text = String::from_utf8_lossy(&output.stdout);
    let mut words = text.split_whitespace();
    let version = words.find(|word| word.starts_with(|first: char| first.is_ascii_digit()));
    Ok(version.unwrap_or("of an unknown version").to_owned())
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
pub mod tests {
    use super::*;
    use fake_youtube::{Answer, READ_ONLY, YouTube};
    use tempfile::TempDir;

    const SCRIPT: &str = "#!/bin/sh\necho 'yt-dlp 2026.12.12'\n";

    pub fn sha256(bytes: &[u8]) -> String {
        save(&mut &*bytes, &mut io::sink(), &|| true).unwrap()
    }

    fn zipped(name: &str, bytes: &[u8]) -> Vec<u8> {
        let mut archive = zip::ZipWriter::new(io::Cursor::new(Vec::new()));
        let options = zip::write::SimpleFileOptions::default();
        archive.start_file(name, options).unwrap();
        archive.write_all(bytes).unwrap();
        archive.finish().unwrap().into_inner()
    }

    fn address(tool: &Tool, file: &str) -> String {
        format!("/{}/releases/latest/download/{file}", tool.project)
    }

    /// Makes a release with this file and a list of checksums.
    fn publish_file(server: &YouTube, tool: &Tool, file: &[u8], sum: &str) {
        // A release has many files.
        let list = format!("{}{sum}  {}\n", "0123  other\n".repeat(1000), tool.file);
        for (name, bytes) in [
            (tool.checksums, list.into_bytes()),
            (tool.file, file.to_vec()),
        ] {
            server.set_answers(&address(tool, name), vec![Answer::WholeAudio(bytes)]);
        }
    }

    fn publish(server: &YouTube, tool: &Tool, script: &str) {
        let file = if tool.file.ends_with(".zip") {
            zipped(tool.name, script.as_bytes())
        } else {
            script.into()
        };
        publish_file(server, tool, &file, &sha256(&file));
    }

    /// Makes releases of both programs, which only print a version.
    pub fn publish_both(server: &YouTube) {
        let [ytdlp, deno] = tools(Platform::HERE, std::env::consts::ARCH).unwrap();
        publish(server, &ytdlp, SCRIPT);
        publish(server, &deno, "#!/bin/sh\necho 'deno 2.9.10 (stable)'\n");
    }

    struct Setup {
        server: YouTube,
        _home: TempDir,
        tools: Tools,
    }

    fn setup() -> Setup {
        let server = YouTube::new();
        publish_both(&server);
        let home = tempfile::tempdir().unwrap();
        let tools = Tools::new(home.path(), &server.origin);
        Setup {
            server,
            _home: home,
            tools,
        }
    }

    impl Setup {
        fn update(&self) -> (std::result::Result<(), String>, Vec<String>) {
            let mut lines = Vec::new();
            let result = self.tools.update(&|| true, &mut |line| lines.push(line));
            (result.map_err(|error| format!("{error:#}")), lines)
        }

        fn error(&self) -> String {
            self.update().0.unwrap_err()
        }

        fn files(&self) -> Vec<String> {
            let folder = std::fs::read_dir(&self.tools.folder).unwrap();
            let names = folder.map(|entry| entry.unwrap().file_name().into_string().unwrap());
            let mut names: Vec<_> = names.collect();
            names.sort();
            names
        }

        fn ytdlp(&self) -> Tool {
            let [ytdlp, _] = tools(Platform::HERE, self.tools.arch).unwrap();
            ytdlp
        }

        fn downloads(&self, tool: &Tool) -> usize {
            self.server.requests(&address(tool, tool.file)).len()
        }
    }

    #[test]
    fn every_computer_gets_files_for_its_processor() {
        for arch in ["x86_64", "aarch64"] {
            let [ytdlp, deno] = tools(Platform::Linux, arch).unwrap();
            assert_eq!(ytdlp.file.ends_with("aarch64"), arch == "aarch64");
            assert_eq!(deno.file, format!("deno-{arch}-unknown-linux-gnu.zip"));
            assert_eq!(deno.checksums, format!("{}.sha256sum", deno.file));
            let [ytdlp, deno] = tools(Platform::Mac, arch).unwrap();
            assert_eq!(ytdlp.file, "yt-dlp_macos");
            assert_eq!(deno.file, format!("deno-{arch}-apple-darwin.zip"));
            assert_eq!(deno.checksums, format!("{}.sha256sum", deno.file));
        }
        let mut setup = setup();
        setup.tools.arch = "riscv64";
        assert_eq!(
            setup.error(),
            "There is no yt-dlp for this computer (riscv64)"
        );
    }

    #[test]
    fn both_programs_are_installed_and_then_left_alone() {
        let setup = setup();
        let (result, lines) = setup.update();
        assert_eq!(result, Ok(()));
        let expected = [
            "Downloading yt-dlp (0 MB)",
            "Installed yt-dlp 2026.12.12",
            "Downloading deno (0 MB)",
            "Installed deno 2.9.10",
        ];
        assert_eq!(lines, expected);
        let files = setup.files();
        assert_eq!(files.len(), 5, "{files:?}");
        for (name, file) in [("deno", 1), ("yt-dlp", 3)] {
            assert_eq!(files[file], name);
            let link = std::fs::read_link(setup.tools.folder.join(name)).unwrap();
            assert_eq!(link, Path::new(&files[file + 1]));
        }
        let output = Command::new(setup.tools.folder.join("deno")).output();
        assert_eq!(output.unwrap().stdout, b"deno 2.9.10 (stable)\n");

        let (result, lines) = setup.update();
        assert_eq!(result, Ok(()));
        assert_eq!(lines, ["yt-dlp is up to date", "deno is up to date"]);
        // One that someone deleted comes back.
        std::fs::remove_file(setup.tools.folder.join("yt-dlp")).unwrap();
        let (_, lines) = setup.update();
        assert_eq!(
            lines[1..],
            ["Installed yt-dlp 2026.12.12", "deno is up to date"]
        );
        assert_eq!(setup.downloads(&setup.ytdlp()), 2);
    }

    #[test]
    fn a_new_version_replaces_the_old_one() {
        let setup = setup();
        setup.update().0.unwrap();
        let new = vec![b' '; 3_000_000];
        let new = format!(
            "#!/bin/sh\necho nothing\n#{}",
            String::from_utf8(new).unwrap()
        );
        publish(&setup.server, &setup.ytdlp(), &new);
        let (result, lines) = setup.update();
        assert_eq!(result, Ok(()));
        let expected = [
            "Downloading yt-dlp (3 MB)",
            "Installed yt-dlp of an unknown version",
            "deno is up to date",
        ];
        assert_eq!(lines, expected);
        let installed = std::fs::read(setup.tools.folder.join("yt-dlp")).unwrap();
        assert!(installed == new.as_bytes());
    }

    #[test]
    fn a_version_that_still_runs_stays_for_a_day() {
        let setup = setup();
        setup.update().0.unwrap();
        let file = |name: &str| setup.tools.folder.join(name);
        let set_hours = |name: &str, hours: u64| {
            let time = SystemTime::now() - Duration::from_secs(hours * 3600);
            File::open(file(name)).unwrap().set_modified(time).unwrap();
        };
        let make_old = |name: &str| set_hours(name, 24);
        let old = std::fs::read_link(file("yt-dlp")).unwrap();
        let old = old.to_str().unwrap();
        make_old(old);
        make_old("checked");
        std::fs::write(file(".tmpNew"), "").unwrap();
        set_hours(".tmpNew", 23);
        std::fs::write(file(".tmpOld"), "").unwrap();
        make_old(".tmpOld");
        publish(
            &setup.server,
            &setup.ytdlp(),
            "#!/bin/sh\necho 2027.01.01\n",
        );
        setup.update().0.unwrap();
        // It was in use until now, although it was installed long ago.
        assert_eq!(std::fs::read(file(old)).unwrap(), SCRIPT.as_bytes());
        assert!(file(".tmpNew").exists() && !file(".tmpOld").exists());
        make_old(old);
        for name in ["yt-dlp", "deno"] {
            make_old(name);
        }
        // What someone else put there is not ours to delete.
        let foreign = [".tmpFolder", "yt-dlp-plugins", "deno.json"];
        std::fs::create_dir(file(foreign[0])).unwrap();
        std::fs::write(file(foreign[1]), "").unwrap();
        std::fs::write(file(foreign[2]), "").unwrap();
        for name in foreign {
            make_old(name);
        }
        setup.update().0.unwrap();
        assert!(!file(old).exists());
        for name in foreign {
            assert!(file(name).exists(), "{name}");
        }
        assert_eq!(setup.files().len(), 9);
    }

    #[test]
    fn a_bad_download_does_not_replace_a_working_program() {
        let setup = setup();
        setup.update().0.unwrap();
        let (before, tool) = (setup.files(), setup.ytdlp());
        let broken = b"#!/bin/sh\nexit 3\n";
        let foreign = b"#!/no/such/shell\n";
        let too_long = "x".repeat(usize::try_from(LIST_LIMIT).unwrap() + 1);
        for (file, sum, expected) in [
            (
                &b"cut"[..],
                sha256(b"whole"),
                "The file is damaged. Try again",
            ),
            (
                broken,
                sha256(broken),
                "It does not run on this computer (exit status: 3)",
            ),
            (
                foreign,
                sha256(foreign),
                "It does not run on this computer: No such file or directory (os error 2)",
            ),
            (
                broken,
                too_long,
                "the response body is larger than request limit",
            ),
        ] {
            publish_file(&setup.server, &tool, file, &sum);
            std::fs::remove_file(setup.tools.checked()).unwrap();
            let error = setup.error();
            assert!(
                error.starts_with(&format!("Failed to download yt-dlp: {expected}")),
                "{error}"
            );
            let old = std::fs::read(setup.tools.folder.join("yt-dlp")).unwrap();
            assert_eq!(old, SCRIPT.as_bytes());
            // A download that does not work here is not repeated all the time.
            let was_downloaded = sum.len() < 100;
            assert_eq!(setup.tools.is_outdated(Duration::MAX), !was_downloaded);
            std::fs::write(setup.tools.checked(), "").unwrap();
            assert_eq!(setup.files(), before);
        }
    }

    #[test]
    fn a_strange_release_is_an_error() {
        let setup = setup();
        let [ytdlp, deno] = tools(Platform::HERE, setup.tools.arch).unwrap();
        // The list has other files only.
        let list = Answer::WholeAudio(b"57fb  yt-dlp.exe\nnonsense\n".to_vec());
        setup
            .server
            .set_answers(&address(&ytdlp, ytdlp.checksums), vec![list]);
        assert_eq!(
            setup.error(),
            "Failed to download yt-dlp: The release has no checksum for it"
        );
        setup
            .server
            .set_answers(&address(&ytdlp, ytdlp.checksums), Vec::new());
        assert!(setup.error().starts_with("Failed to download yt-dlp: "));
        publish_both(&setup.server);
        let archive = zipped("something else", b"");
        publish_file(&setup.server, &deno, &archive, &sha256(&archive));
        assert!(setup.error().starts_with("Failed to download deno: "));
        publish_file(&setup.server, &deno, b"no archive", &sha256(b"no archive"));
        assert!(setup.error().starts_with("Failed to download deno: "));
        // Without a connection, another try soon costs nothing.
        std::fs::remove_file(setup.tools.checked()).unwrap();
        let link = setup.tools.folder.join("yt-dlp");
        std::fs::remove_file(&link).unwrap();
        let list = address(&deno, deno.checksums);
        setup.server.set_answers(&list, Vec::new());
        assert!(setup.error().starts_with("Failed to download deno: "));
        assert!(link.exists() && setup.tools.is_outdated(Duration::MAX));
    }

    #[test]
    fn a_folder_that_cannot_exist_is_reported() {
        let mut setup = setup();
        setup.tools.folder = Path::new(READ_ONLY).join("no");
        let error = setup.error();
        assert!(
            error.starts_with(&format!("Failed to create {READ_ONLY}/no: ")),
            "{error}"
        );
    }

    #[test]
    fn a_download_stops_when_nobody_wants_it() {
        let setup = setup();
        let error = setup.tools.update(&|| false, &mut |_| {}).unwrap_err();
        assert_eq!(
            format!("{error:#}"),
            "Failed to download yt-dlp: Shutting down"
        );
        assert_eq!(setup.files(), [""; 0]);
    }

    #[test]
    fn the_last_check_has_an_age() {
        let setup = setup();
        let day = Duration::from_secs(24 * 60 * 60);
        assert!(setup.tools.is_outdated(day));
        setup.update().0.unwrap();
        assert!(!setup.tools.is_outdated(day));
        assert!(setup.tools.is_outdated(Duration::ZERO));
        let set = |time| {
            let file = std::fs::File::options()
                .write(true)
                .open(setup.tools.checked());
            file.unwrap().set_modified(time).unwrap();
        };
        set(std::time::SystemTime::now() - 2 * day);
        assert!(setup.tools.is_outdated(day));
        // The clock was wrong back then.
        set(std::time::SystemTime::now() + 2 * day);
        assert!(setup.tools.is_outdated(day));
    }

    #[test]
    fn our_folder_comes_before_the_others() {
        let mut tools = Tools::new(Path::new("/home/me"), ORIGIN);
        let inherited = std::env::var("PATH").unwrap();
        let usual = format!("/home/me/.local/share/ytmusicfs/bin:{inherited}");
        tools.platform = Platform::Linux;
        assert_eq!(tools.path(), *usual);
        tools.platform = Platform::Mac;
        let path = format!("{usual}:/opt/homebrew/bin:/usr/local/bin");
        assert_eq!(tools.path(), *path);
    }

    /// A Mac runs it anyway.
    #[test]
    #[cfg(target_os = "linux")]
    fn a_busy_program_gets_some_time() {
        let mut file = NamedTempFile::new().unwrap();
        file.write_all(SCRIPT.as_bytes()).unwrap();
        file.as_file()
            .set_permissions(PermissionsExt::from_mode(0o755))
            .unwrap();
        // The kernel does not run a file that someone can still write to.
        let program = file.into_temp_path();
        let writer = std::fs::File::options().write(true).open(&program).unwrap();
        let error = version(&program, 0).unwrap_err();
        assert!(format!("{error:#}").contains("Text file busy"), "{error:#}");
        let closes = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(50));
            drop(writer);
        });
        assert_eq!(version(&program, BUSY_RETRIES).unwrap(), "2026.12.12");
        closes.join().unwrap();
    }
}
