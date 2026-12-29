//! Connects the kernel's requests to the library.
//!
//! The kernel names files by number, and one thread receives its requests. That thread only
//! answers what is on this computer. Anything slower gets a thread of its own, so a song that
//! is loading never blocks a folder listing.

use std::collections::HashMap;
use std::ffi::OsStr;
use std::sync::{Arc, Mutex};
use std::time::{Instant, UNIX_EPOCH};

use fuser::{
    Errno, FileAttr, FileHandle, FileType, Filesystem, FopenFlags, Generation, INodeNo, LockOwner,
    OpenFlags, ReplyAttr, ReplyData, ReplyDirectory, ReplyEmpty, ReplyEntry, ReplyOpen, Request,
};
use nix::unistd::{getgid, getuid};

use crate::fs::{Attributes, Core, Entry, OpenFile};
use crate::library::parent_and_name;
use crate::stats::Operation;
use crate::system::Platform;
use crate::util::{lock, spawn};

/// Fills the unused fields of the answer "no such file".
const MISSING: Attributes = Attributes {
    is_folder: false,
    size: 0,
    time: UNIX_EPOCH,
};

/// The numbers of the paths the kernel has seen. A library has a limited number of paths, so
/// they are never forgotten.
struct Inodes {
    paths: Vec<Arc<str>>,
    numbers: HashMap<Arc<str>, u64>,
}

impl Inodes {
    fn new() -> Self {
        let mut inodes = Self {
            paths: Vec::new(),
            numbers: HashMap::new(),
        };
        inodes.number("/");
        inodes
    }

    /// The root is 1, as the kernel expects.
    fn number(&mut self, path: &str) -> INodeNo {
        if let Some(&number) = self.numbers.get(path) {
            return INodeNo(number);
        }
        let path: Arc<str> = path.into();
        self.paths.push(Arc::clone(&path));
        let number = self.paths.len() as u64;
        self.numbers.insert(path, number);
        INodeNo(number)
    }

    fn path(&self, number: INodeNo) -> Option<Arc<str>> {
        let index = usize::try_from(number.0.checked_sub(1)?).ok()?;
        self.paths.get(index).cloned()
    }
}

/// Things the kernel holds open, by handle.
struct Opened<T> {
    last: u64,
    items: HashMap<u64, Arc<T>>,
}

impl<T> Opened<T> {
    fn new() -> Mutex<Self> {
        Mutex::new(Self {
            last: 0,
            items: HashMap::new(),
        })
    }

    fn add(&mut self, item: T) -> FileHandle {
        self.last += 1;
        self.items.insert(self.last, Arc::new(item));
        FileHandle(self.last)
    }

    fn get(&self, handle: FileHandle) -> Option<Arc<T>> {
        self.items.get(&handle.0).cloned()
    }

    fn find(&self, accept: impl Fn(&T) -> bool) -> Option<Arc<T>> {
        self.items.values().find(|item| accept(item)).cloned()
    }

    fn remove(&mut self, handle: FileHandle) -> Option<Arc<T>> {
        self.items.remove(&handle.0)
    }
}

/// An open file, and the number of its path.
struct Open {
    number: INodeNo,
    file: OpenFile,
}

/// An entry of an open folder: its number, kind and name.
type Listed = (INodeNo, FileType, String);

/// What requests on other threads need too.
struct Shared {
    core: Arc<Core>,
    /// A Mac reads a file only as far as the size it knows, and reads a folder again only when
    /// the time of the folder has changed.
    platform: Platform,
    uid: u32,
    gid: u32,
    inodes: Mutex<Inodes>,
    files: Mutex<Opened<Open>>,
    /// The last size of each file that the kernel was told.
    sizes: Mutex<HashMap<INodeNo, u64>>,
    folders: Mutex<Opened<Vec<Listed>>>,
}

pub struct Fuse {
    shared: Arc<Shared>,
}

impl Shared {
    /// Describes a file to the kernel.
    fn attributes(&self, number: INodeNo, attributes: &Attributes) -> FileAttr {
        lock(&self.sizes).insert(number, attributes.size);
        let mut time = attributes.time;
        if attributes.is_folder && self.platform == Platform::Mac {
            time = time.max(self.core.library.changed());
        }
        let (kind, perm, nlink) = if attributes.is_folder {
            (FileType::Directory, 0o755, 2)
        } else {
            (FileType::RegularFile, 0o644, 1)
        };
        FileAttr {
            ino: number,
            size: attributes.size,
            blocks: attributes.size.div_ceil(512),
            atime: time,
            mtime: time,
            ctime: time,
            crtime: time,
            kind,
            perm,
            nlink,
            uid: self.uid,
            gid: self.gid,
            rdev: 0,
            blksize: 4096,
            flags: 0,
        }
    }

    fn open_file(&self, number: INodeNo, handle: Option<FileHandle>) -> Option<Arc<Open>> {
        let files = lock(&self.files);
        let same = || files.find(|open| open.number == number);
        handle.and_then(|handle| files.get(handle)).or_else(same)
    }

    /// Whether a program that asks for the size of this file now would get a guess, and cut its
    /// end off or add zeros to it.
    ///
    /// A Mac also asks as a part of opening and closing a file, and only then names the handle.
    /// Nobody can use the folder until it has the first answer, and nobody wants the second one.
    fn would_guess(&self, handle: Option<FileHandle>, open: &Open) -> bool {
        self.platform == Platform::Mac && handle.is_none() && !self.core.knows_size(&open.file)
    }

    fn open_attributes(&self, open: &Open) -> Attributes {
        if self.platform == Platform::Mac {
            self.core.tell_size(&open.file);
        }
        self.core.open_attributes(&open.file)
    }

    fn path(&self, number: INodeNo) -> Result<Arc<str>, Errno> {
        lock(&self.inodes).path(number).ok_or(Errno::ENOENT)
    }

    /// Counts an operation, unless it is someone watching `status.json`.
    fn used(&self, operation: Operation, path: &str) {
        if !path.starts_with("/.ytmusicfs") {
            self.core.stats.used(operation);
        }
    }

    /// Adds the numbers of a folder's entries, and the two entries that every folder has.
    fn listed(&self, path: &str, entries: Vec<Entry>) -> Vec<Listed> {
        let mut inodes = lock(&self.inodes);
        let parent = match parent_and_name(path).0 {
            "" => "/",
            parent => parent,
        };
        let dots = [(path, "."), (parent, "..")];
        let mut listed = Vec::with_capacity(entries.len() + dots.len());
        for (path, name) in dots {
            listed.push((inodes.number(path), FileType::Directory, name.to_owned()));
        }
        let folder = path.trim_end_matches('/');
        for entry in entries {
            let number = inodes.number(&format!("{folder}/{}", entry.name));
            let kind = if entry.is_folder {
                FileType::Directory
            } else {
                FileType::RegularFile
            };
            listed.push((number, kind, entry.name));
        }
        listed
    }
}

impl Fuse {
    pub fn new(core: Arc<Core>, platform: Platform) -> Self {
        Self {
            shared: Arc::new(Shared {
                core,
                platform,
                uid: getuid().as_raw(),
                gid: getgid().as_raw(),
                inodes: Mutex::new(Inodes::new()),
                files: Opened::new(),
                sizes: Mutex::default(),
                folders: Opened::new(),
            }),
        }
    }

    /// Answers a request about `target`: right away when `peek` can, and otherwise from a
    /// thread that may `wait`.
    fn answer<C, T, R>(
        &self,
        reply: R,
        target: Result<C, Errno>,
        peek: impl FnOnce(&Shared, &C) -> Option<Result<T, nix::errno::Errno>>,
        wait: impl FnOnce(&Shared, &C) -> Result<T, nix::errno::Errno> + Send + 'static,
        send: impl FnOnce(&Shared, R, Result<(C, T), Errno>) + Send + 'static,
    ) where
        C: Send + 'static,
        R: Send + 'static,
    {
        let target = match target {
            Ok(target) => target,
            Err(error) => return send(&self.shared, reply, Err(error)),
        };
        let finish = |shared: &Shared, target, result: Result<T, nix::errno::Errno>| {
            let result = result.map(|value| (target, value));
            send(
                shared,
                reply,
                result.map_err(|error| Errno::from_i32(error as i32)),
            );
        };
        if let Some(result) = peek(&self.shared, &target) {
            return finish(&self.shared, target, result);
        }
        let shared = Arc::clone(&self.shared);
        // When there is no thread, the unsent reply answers with an error by itself.
        let _started = spawn("request", move || {
            let result = wait(&shared, &target);
            finish(&shared, target, result);
        });
    }
}

impl Filesystem for Fuse {
    fn lookup(&self, _request: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEntry) {
        let started = Instant::now();
        // No name in the library has bytes that are not text.
        let name = name.to_str().ok_or(Errno::ENOENT);
        let path = self.shared.path(parent).and_then(|parent| {
            let path = format!("{}/{}", parent.trim_end_matches('/'), name?);
            self.shared.used(Operation::Getattr, &path);
            Ok(path)
        });
        self.answer(
            reply,
            path,
            |shared, path| shared.core.peek_attributes(path),
            |shared, path| shared.core.attributes(path),
            move |shared, reply, result| {
                let (stats, timing) = (&shared.core.stats, shared.core.timing());
                stats.spent(Operation::Getattr, started.elapsed());
                match result {
                    Ok((path, found)) => {
                        let number = lock(&shared.inodes).number(&path);
                        // Someone who plays the file must not see the end of another one.
                        let open = shared.open_file(number, None);
                        let open = open.map(|open| shared.open_attributes(&open));
                        let attributes = shared.attributes(number, &open.unwrap_or(found));
                        reply.entry(&timing.kernel_memory, &attributes, Generation(0));
                    }
                    Err(Errno::ENOENT) => {
                        // Number 0 lets the kernel remember that there is no such file.
                        let missing = shared.attributes(INodeNo(0), &MISSING);
                        reply.entry(&timing.kernel_missing_memory, &missing, Generation(0));
                    }
                    Err(error) => reply.error(error),
                }
            },
        );
    }

    fn getattr(
        &self,
        _request: &Request,
        number: INodeNo,
        handle: Option<FileHandle>,
        reply: ReplyAttr,
    ) {
        let started = Instant::now();
        let path = self.shared.path(number);
        let path = path.inspect(|path| self.shared.used(Operation::Getattr, path));
        self.answer(
            reply,
            path,
            move |shared, path| {
                // A file that is open keeps its attributes when its folder forgets it.
                let Some(open) = shared.open_file(number, handle) else {
                    return shared.core.peek_attributes(path);
                };
                let is_right = !shared.would_guess(handle, &open);
                is_right.then(|| Ok(shared.open_attributes(&open)))
            },
            move |shared, path| {
                let open = shared.open_file(number, handle);
                let Some(open) = open.filter(|_| shared.platform == Platform::Mac) else {
                    return shared.core.attributes(path);
                };
                // Without an answer, a guess is better than an error: after that, a Mac does not
                // close the file anymore. Whoever reads it then gets the error.
                shared.core.learn_size(&open.file);
                Ok(shared.open_attributes(&open))
            },
            move |shared, reply, result| {
                let (stats, timing) = (&shared.core.stats, shared.core.timing());
                stats.spent(Operation::Getattr, started.elapsed());
                match result {
                    Ok((_, found)) => {
                        let attributes = shared.attributes(number, &found);
                        reply.attr(&timing.kernel_memory, &attributes);
                    }
                    Err(error) => reply.error(error),
                }
            },
        );
    }

    /// Takes the listing once, so that a refresh cannot change it while it is being read.
    fn opendir(&self, _request: &Request, number: INodeNo, _flags: OpenFlags, reply: ReplyOpen) {
        let started = Instant::now();
        let path = self.shared.path(number);
        let path = path.inspect(|path| self.shared.used(Operation::Readdir, path));
        self.answer(
            reply,
            path,
            |shared, path| shared.core.peek_entries(path),
            |shared, path| shared.core.entries(path),
            move |shared, reply, result| {
                let stats = &shared.core.stats;
                stats.spent(Operation::Readdir, started.elapsed());
                match result {
                    Ok((path, entries)) => {
                        let listed = shared.listed(&path, entries);
                        let handle = lock(&shared.folders).add(listed);
                        reply.opened(handle, FopenFlags::empty());
                    }
                    Err(error) => reply.error(error),
                }
            },
        );
    }

    fn readdir(
        &self,
        _request: &Request,
        _number: INodeNo,
        handle: FileHandle,
        offset: u64,
        mut reply: ReplyDirectory,
    ) {
        // The kernel only sends handles that it got from us.
        let listed = lock(&self.shared.folders).get(handle).unwrap_or_default();
        let skipped = usize::try_from(offset).unwrap_or(usize::MAX);
        let mut rest = (1..).zip(listed.iter()).skip(skipped);
        // Stops when the reply is full. The kernel then asks again from there.
        let _full = rest.any(|(next, (number, kind, name))| reply.add(*number, next, *kind, name));
        reply.ok();
    }

    fn releasedir(
        &self,
        _request: &Request,
        _number: INodeNo,
        handle: FileHandle,
        _flags: OpenFlags,
        reply: ReplyEmpty,
    ) {
        lock(&self.shared.folders).remove(handle);
        reply.ok();
    }

    fn open(
        &self,
        _request: &Request,
        number: INodeNo,
        _flags: OpenFlags,
        _kill_suid_gid: bool,
        reply: ReplyOpen,
    ) {
        let path = self.shared.path(number);
        let path = path.inspect(|path| self.shared.used(Operation::Open, path));
        self.answer(
            reply,
            path,
            |shared, path| shared.core.peek_open(path),
            |shared, path| shared.core.open(path),
            move |shared, reply, result| match result {
                Ok((_, (file, final_size))) => {
                    // The kernel stops at the size it knows. When that one is not right, it
                    // must ask us for every read.
                    let known = lock(&shared.sizes).get(&number).copied();
                    let flags = if final_size.is_some() && final_size == known {
                        FopenFlags::empty()
                    } else {
                        FopenFlags::FOPEN_DIRECT_IO
                    };
                    let handle = lock(&shared.files).add(Open { number, file });
                    reply.opened(handle, flags);
                }
                Err(error) => reply.error(error),
            },
        );
    }

    fn read(
        &self,
        _request: &Request,
        _number: INodeNo,
        handle: FileHandle,
        offset: u64,
        size: u32,
        _flags: OpenFlags,
        _lock_owner: Option<LockOwner>,
        reply: ReplyData,
    ) {
        let file = lock(&self.shared.files).get(handle).ok_or(Errno::EBADF);
        let size = usize::try_from(size).unwrap_or(usize::MAX);
        self.answer(
            reply,
            file,
            |shared, open| shared.core.peek_read(&open.file, offset, size),
            move |shared, open| shared.core.read(&open.file, offset, size),
            |_, reply, result| match result {
                Ok((_, data)) => reply.data(&data),
                Err(error) => reply.error(error),
            },
        );
    }

    fn release(
        &self,
        _request: &Request,
        _number: INodeNo,
        handle: FileHandle,
        _flags: OpenFlags,
        _lock_owner: Option<LockOwner>,
        _flush: bool,
        reply: ReplyEmpty,
    ) {
        let file = lock(&self.shared.files).remove(handle);
        let busy = file.filter(|open| !self.shared.core.try_close(&open.file));
        if let Some(open) = busy {
            // Someone else still waits for the size, and everyone else must not.
            let shared = Arc::clone(&self.shared);
            let _started = spawn("release", move || shared.core.close(&open.file));
        }
        reply.ok();
    }
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use super::*;
    use crate::fs::Trigger;
    use crate::fs::tests::{quick, setup};
    use crate::mount::tests::Mounted;
    use fake_youtube::{Answer, audio, eventually};
    use std::fs::{self, File};
    use std::io::{ErrorKind, Read};
    use std::os::unix::fs::{DirEntryExt, FileExt, MetadataExt};
    use std::path::Path;
    use std::time::Duration;

    fn names(path: &Path) -> Vec<String> {
        let entries = fs::read_dir(path).unwrap();
        let names = entries.map(|entry| entry.unwrap().file_name().into_string().unwrap());
        names.collect()
    }

    /// What a Mac asks for, with a kernel that asks for nothing else.
    #[test]
    #[cfg(target_os = "linux")]
    fn a_mac_waits_for_the_real_size_without_locking_the_folder() {
        let setup = setup(quick());
        let data = audio(700_000, 1);
        setup.youtube.set_track("a1", "141", &data);
        setup.youtube.set_ytdlp("a2", &["HANG".into()]);
        let folder = tempfile::tempdir().unwrap();
        let fuse = Fuse::new(Arc::clone(&setup.core), Platform::Mac);
        let config = crate::mount::config();
        let mounted = fuser::spawn_mount(fuse, folder.path(), &config).unwrap();
        let path = |path: &str| folder.path().join(path);

        let track = path("playlists/Mix/Artist - One.m4a");
        let size = |file: &File| file.metadata().unwrap().len();
        assert!(fs::metadata(&track).unwrap().len() > 700_000);
        let files = [&track; 2].map(|track| File::open(track).unwrap());
        assert_eq!(setup.youtube.calls_about("a1"), 0);
        // It asks for everyone who wants to know the size, or to read.
        assert_eq!(files.each_ref().map(size), [700_000; 2]);
        assert!(fs::read(&track).unwrap() == data);
        // Nothing has to be learned the second time.
        let time_to_read = || setup.core.stats.report().0["read_total_ms"].clone();
        let (requests, time) = (setup.youtube.calls_about("a1"), time_to_read());
        let file = File::open(&track).unwrap();
        assert_eq!(size(&file), 700_000);
        assert_eq!(setup.youtube.calls_about("a1"), requests);
        assert_eq!(time_to_read(), time);
        assert!(!fs::read(path(".ytmusicfs/status.json")).unwrap().is_empty());

        // Everyone else can use the folder until the size is known. Nobody gets a wrong one.
        let slow = File::open(path("playlists/Mix/Artist - Two.m4a")).unwrap();
        let slow = std::thread::spawn(move || slow.metadata());
        eventually("the slow track", || setup.youtube.calls_about("a2") == 1);
        assert_eq!(names(&path("playlists/Mix")).len(), 2);
        assert!(fs::read(&track).unwrap() == data);
        assert!(!slow.is_finished());
        // An error would make a Mac forget to close the file.
        setup.core.stop();
        assert_eq!(slow.join().unwrap().unwrap().len(), 100 * 34 * 1024);
        drop((file, files, mounted));
    }

    #[test]
    #[cfg(target_os = "linux")]
    fn a_song_can_be_closed_while_someone_waits_for_its_size() {
        let setup = setup(quick());
        setup.youtube.set_ytdlp("a2", &["HANG".into()]);
        let folder = tempfile::tempdir().unwrap();
        let fuse = Fuse::new(Arc::clone(&setup.core), Platform::Mac);
        let shared = Arc::clone(&fuse.shared);
        let config = crate::mount::config();
        let mounted = fuser::spawn_mount(fuse, folder.path(), &config).unwrap();
        let track = folder.path().join("playlists/Mix/Artist - Two.m4a");
        let open = File::open(&track).unwrap();
        let slow = std::thread::spawn(move || fs::metadata(track).unwrap().len());
        eventually("the slow track", || setup.youtube.calls_about("a2") == 1);
        drop(open);
        // The kernel says so some time later.
        eventually("the closed file", || {
            lock(&shared.files).find(|_| true).is_none()
        });
        // Everyone else can go on.
        assert_eq!(names(&folder.path().join("playlists/Mix")).len(), 2);
        assert_eq!(setup.core.closed_songs(), 0);
        assert!(!slow.is_finished());
        setup.core.stop();
        slow.join().unwrap();
        eventually("the end of the file", || setup.core.closed_songs() == 1);
        drop(mounted);
    }

    /// Finder does this with every song that it shows.
    #[test]
    fn a_song_is_opened_and_closed_without_waiting() {
        let setup = setup(quick());
        setup.youtube.set_track("a1", "141", &audio(700_000, 1));
        let folder = tempfile::tempdir().unwrap();
        let fuse = Fuse::new(Arc::clone(&setup.core), Platform::Mac);
        let config = crate::mount::config();
        let mounted = fuser::spawn_mount(fuse, folder.path(), &config).unwrap();
        let open = || File::open(folder.path().join("playlists/Mix/Artist - One.m4a")).unwrap();
        drop(open());
        assert_eq!(setup.youtube.calls_about("a1"), 0);
        // Only someone who wants to know the size waits for it.
        assert_eq!(open().metadata().unwrap().len(), 700_000);
        assert_eq!(setup.youtube.calls_about("a1"), 1);
        drop(mounted);
    }

    /// On a Mac, only a question that is a part of opening or closing a file names the handle.
    #[test]
    fn a_question_with_a_handle_is_not_about_the_size() {
        let setup = setup(quick());
        let mac = Fuse::new(Arc::clone(&setup.core), Platform::Mac).shared;
        let linux = Fuse::new(Arc::clone(&setup.core), Platform::Linux).shared;
        let track = "/playlists/Mix/Artist - Two.m4a";
        let open = |path| Open {
            number: INodeNo(1),
            file: setup.core.open(path).unwrap().0,
        };
        let (song, status) = (open(track), open("/.ytmusicfs/status.json"));
        let handle = Some(FileHandle(1));
        assert!(mac.would_guess(None, &song));
        assert!(!mac.would_guess(handle, &song));
        assert!(!mac.would_guess(None, &status));
        assert!(!linux.would_guess(None, &song));
        setup.core.read(&song.file, 0, 1).unwrap();
        assert!(!mac.would_guess(None, &song));
        assert!(setup.core.try_close(&status.file));
        assert_eq!(setup.core.closed_songs(), 0);
        assert!(setup.core.try_close(&song.file));
        assert_eq!(setup.core.closed_songs(), 1);
    }

    #[test]
    fn a_mac_only_reads_a_song_with_the_size_it_was_told() {
        for platform in [Platform::Mac, Platform::Linux] {
            let setup = setup(quick());
            let shared = Fuse::new(Arc::clone(&setup.core), platform).shared;
            let open = || Open {
                number: INodeNo(1),
                file: setup
                    .core
                    .open("/playlists/Mix/Artist - One.m4a")
                    .unwrap()
                    .0,
            };
            let old = audio(2_000_000, 1);
            setup.youtube.set_track("a1", "140", &old);
            setup.core.learn_size(&open().file);
            let song = open();
            assert_eq!(shared.open_attributes(&song).size, 2_000_000);
            // YouTube has a better one now, and someone else reads that.
            let data = audio(3_000_000, 2);
            setup.youtube.set_track("a1", "141", &data);
            let expired = Answer::Error(403, String::new());
            let answers = vec![expired, Answer::Audio(data)];
            setup.youtube.set_answers("/audio/a1", answers);
            let other = || setup.core.read(&open().file, 1_000_000, 9);
            assert!(other().is_err() && other().is_ok());

            let read = || setup.core.read(&song.file, 0, 9);
            assert_eq!(read().is_err(), platform == Platform::Mac);
            assert_eq!(shared.open_attributes(&song).size, 3_000_000);
            assert!(read().is_ok());
        }
    }

    #[test]
    #[cfg(target_os = "linux")]
    fn a_mac_can_try_a_song_again() {
        let setup = setup(quick());
        let folder = tempfile::tempdir().unwrap();
        let fuse = Fuse::new(Arc::clone(&setup.core), Platform::Mac);
        let config = crate::mount::config();
        let mounted = fuser::spawn_mount(fuse, folder.path(), &config).unwrap();
        let track = folder.path().join("playlists/Mix/Artist - One.m4a");
        let guess = 61 * 34 * 1024;
        let size = |file: &File| file.metadata().unwrap().len();
        setup.youtube.set_ytdlp("a1", &["ERROR: Offline".into()]);
        let failed = File::open(&track).unwrap();
        assert_eq!(size(&failed), guess);
        assert!(failed.read_at(&mut [0; 10], 0).is_err());
        // Nobody closed the first one yet.
        let data = audio(700_000, 1);
        setup.youtube.set_track("a1", "141", &data);
        assert_eq!(fs::metadata(&track).unwrap().len(), guess);
        assert!(fs::read(&track).unwrap() == data);
        drop(failed);
        assert_eq!(fs::metadata(&track).unwrap().len(), 700_000);
        drop(mounted);
    }

    #[test]
    fn a_mac_sees_that_a_folder_has_changed() {
        let setup = setup(quick());
        let folder = tempfile::tempdir().unwrap();
        let fuse = Fuse::new(Arc::clone(&setup.core), Platform::Mac);
        let config = crate::mount::config();
        let mounted = fuser::spawn_mount(fuse, folder.path(), &config).unwrap();
        let path = |path: &str| folder.path().join(path);
        let time = |name: &str| fs::metadata(path(name)).unwrap().modified().unwrap();
        let folders = ["playlists", "playlists/Mix"];
        assert_eq!(names(&path("playlists/Mix")).len(), 2);
        let (before, of_track) = (folders.map(time), time("playlists/Mix/Artist - One.m4a"));
        assert_eq!(folders.map(time), before);
        std::thread::sleep(Duration::from_millis(5));
        let library = &setup.core.library;
        library.mark_unavailable("a2", "/playlists/Mix/Artist - Two.m4a", "gone");
        eventually("the new times", || {
            let mut times = folders.map(time).into_iter().zip(before);
            times.all(|(now, then)| now > then)
        });
        assert_eq!(names(&path("playlists/Mix")), ["Artist - One.m4a"]);
        assert_eq!(time("playlists/Mix/Artist - One.m4a"), of_track);
        drop(mounted);
    }

    /// A Mac keeps the last folders for a minute, in case someone goes on.
    #[test]
    #[cfg(target_os = "linux")]
    fn a_closed_folder_is_forgotten() {
        let setup = setup(quick());
        let folder = tempfile::tempdir().unwrap();
        let fuse = Fuse::new(Arc::clone(&setup.core), Platform::HERE);
        let shared = Arc::clone(&fuse.shared);
        let config = fuser::Config::default();
        let _mounted = fuser::spawn_mount(fuse, folder.path(), &config).unwrap();
        let opened = fs::read_dir(folder.path()).unwrap();
        assert_eq!(lock(&shared.folders).items.len(), 1);
        drop(opened);
        // The kernel tells it a moment later.
        eventually("the end", || lock(&shared.folders).items.is_empty());
    }

    #[test]
    fn folders_and_tracks_look_like_files_of_this_user() {
        let mounted = Mounted::new(quick());
        let track = mounted.path("playlists/Mix/Artist - Two.m4a");
        // Before its folder was ever listed.
        let metadata = fs::metadata(&track).unwrap();
        assert!(metadata.is_file());
        assert_eq!(metadata.mode() & 0o7777, 0o644);
        assert_eq!(metadata.nlink(), 1);
        assert_eq!(metadata.len(), 100 * 34 * 1024);
        assert_eq!(metadata.blocks(), 100 * 34 * 2);
        assert_eq!(metadata.uid(), getuid().as_raw());
        assert_eq!(metadata.gid(), getgid().as_raw());
        let folder = || fs::metadata(mounted.path("playlists/Mix")).unwrap();
        let time = metadata.modified().unwrap();
        // A Mac asks again after a second.
        eventually("the time", || folder().modified().unwrap() == time);
        let folder = folder();
        assert!(folder.is_dir());
        assert_eq!(folder.mode() & 0o7777, 0o755);
        assert_eq!(folder.nlink(), 2);
        assert_eq!(
            names(&mounted.path("")),
            ["playlists", "liked_songs", "albums", ".ytmusicfs"]
        );
        let entries = fs::read_dir(mounted.path("playlists/Mix")).unwrap();
        for entry in entries {
            let entry = entry.unwrap();
            assert!(entry.file_type().unwrap().is_file());
            assert_eq!(entry.ino(), fs::metadata(entry.path()).unwrap().ino());
        }
        let parent = fs::metadata(mounted.path("playlists/Mix/..")).unwrap();
        assert_eq!(
            parent.ino(),
            fs::metadata(mounted.path("playlists")).unwrap().ino()
        );
    }

    #[test]
    fn a_long_folder_is_listed_completely() {
        let setup = setup(quick());
        let ids: Vec<_> = (0..2000).map(|number| format!("t{number}")).collect();
        let tracks: Vec<_> = ids
            .iter()
            .map(|id| (id.as_str(), id.as_str(), "A", 61))
            .collect();
        setup.youtube.set_playlist("PL1", &tracks);
        // Those that are downloaded at once.
        for id in ids.iter().take(8) {
            setup.youtube.set_track(id, "141", &audio(5000, 1));
        }
        let mounted = Mounted::with(setup);
        let expected: Vec<_> = ids.iter().map(|id| format!("A - {id}.m4a")).collect();
        assert_eq!(names(&mounted.path("playlists/Mix")), expected);
        let shared = &mounted.setup.core.stats;
        assert!(shared.get("readdir") >= 1);
    }

    #[test]
    fn a_folder_lists_itself_and_its_parent() {
        let mounted = Mounted::new(quick());
        let list = |path: &str| {
            let mut folder = nix::dir::Dir::open(
                &mounted.path(path),
                nix::fcntl::OFlag::O_RDONLY,
                nix::sys::stat::Mode::empty(),
            )
            .unwrap();
            let entries = folder.iter().map(|entry| {
                let entry = entry.unwrap();
                (entry.file_name().to_str().unwrap().to_owned(), entry.ino())
            });
            entries.take(2).collect::<Vec<_>>()
        };
        let number = |path: &str| fs::metadata(mounted.path(path)).unwrap().ino();
        let dots = |own: &str, parent: &str| {
            [
                (".".to_owned(), number(own)),
                ("..".to_owned(), number(parent)),
            ]
        };
        assert_eq!(list("playlists/Mix"), dots("playlists/Mix", "playlists"));
        assert_eq!(list("playlists"), dots("playlists", ""));
        assert_eq!(list(""), dots("", ""));
    }

    #[test]
    fn a_track_can_be_read_to_its_real_end() {
        let setup = setup(quick());
        let data = audio(700_000, 1);
        setup.youtube.set_track("a1", "141", &data);
        let mounted = Mounted::with(setup);
        let path = mounted.path("playlists/Mix/Artist - One.m4a");
        let mut file = File::open(&path).unwrap();
        // Its real size is smaller than the estimate. Only a Mac waits for it.
        let is_guess = file.metadata().unwrap().len() > 700_000;
        assert_eq!(is_guess, Platform::HERE == Platform::Linux);
        let mut read = Vec::new();
        file.read_to_end(&mut read).unwrap();
        assert!(read == data);
        eventually("the real size", || {
            fs::metadata(&path).unwrap().len() == 700_000
        });
        let core = &mounted.setup.core;
        assert_eq!(core.stats.get("open"), 1);
        assert!(core.stats.get("read") > 1);
        drop(file);
        let status = || {
            let text = fs::read(mounted.path(".ytmusicfs/status.json")).unwrap();
            serde_json::from_slice::<serde_json::Value>(&text).unwrap()
        };
        eventually("the end of the handle", || {
            status()["recent_handles"][0]["video_id"] == "a1"
        });
        // Watching the status does not count as use.
        assert_eq!(status()["stats"]["open"], 1);
        for name in ["getattr", "readdir", "read"] {
            let spent = &status()["stats"][format!("{name}_total_ms")];
            assert_eq!(spent.as_f64() > Some(0.0), name != "readdir", "{name}");
        }
        names(&mounted.path("playlists/Mix"));
        let has_time = || status()["stats"]["readdir_total_ms"].as_f64() > Some(0.0);
        if Platform::HERE == Platform::Mac {
            // It shows the text of a moment ago while another process of this user has the file
            // open. A mount that another test starts has a process of its own, which is a copy of
            // this one and needs an instant to close its files.
            eventually("the time of the folder", has_time);
        }
        assert!(has_time());
    }

    #[test]
    #[cfg(target_os = "linux")]
    fn a_finished_track_is_read_from_memory_the_second_time() {
        let mounted = Mounted::new(quick());
        let core = &mounted.setup.core;
        let data = audio(100_000, 1);
        mounted.setup.youtube.set_track("a1", "141", &data);
        let path = mounted.path("playlists/Mix/Artist - One.m4a");
        let reads_of_two_passes = || {
            let file = File::open(&path).unwrap();
            let mut buffer = vec![0; 4096];
            file.read_exact_at(&mut buffer, 0).unwrap();
            let before = core.stats.get("read");
            file.read_exact_at(&mut buffer, 0).unwrap();
            assert!(buffer == data[..4096]);
            core.stats.get("read") - before
        };
        assert_eq!(reads_of_two_passes(), 1);
        // Opening its folder downloads it.
        names(&mounted.path("playlists/Mix"));
        eventually("the download", || core.stats.get("precache_completed") >= 1);
        assert_eq!(reads_of_two_passes(), 0);
    }

    #[test]
    fn a_track_that_loads_does_not_block_the_others() {
        let setup = setup(quick());
        setup.youtube.set_ytdlp("a1", &["HANG".into()]);
        setup.youtube.set_track("a2", "141", &audio(5000, 1));
        let mounted = Mounted::with(setup);
        let slow = mounted.path("playlists/Mix/Artist - One.m4a");
        let reader = std::thread::spawn(move || File::open(slow)?.read_at(&mut [0; 10], 0));
        eventually("the slow track", || {
            mounted.setup.youtube.calls_about("a1") == 1
        });
        let other = fs::read(mounted.path("playlists/Mix/Artist - Two.m4a")).unwrap();
        assert_eq!(other.len(), 5000);
        assert_eq!(names(&mounted.path("playlists/Mix")).len(), 2);
        assert_eq!(names(&mounted.path("albums")), ["First"]);
        assert!(!reader.is_finished());
        drop(mounted);
        assert!(reader.join().unwrap().is_err());
    }

    #[test]
    #[cfg(target_os = "linux")]
    fn the_kernel_remembers_what_exists_and_what_does_not() {
        let mut timing = quick();
        timing.kernel_memory = Duration::from_secs(60);
        let mounted = Mounted::new(timing);
        let check = || {
            assert!(fs::metadata(mounted.path("playlists/Mix")).is_ok());
            let other = fs::metadata(mounted.path("playlists/Other"));
            assert_eq!(other.unwrap_err().kind(), ErrorKind::NotFound);
        };
        check();
        let asked = mounted.setup.core.stats.get("getattr");
        check();
        assert_eq!(mounted.setup.core.stats.get("getattr"), asked);
    }

    #[test]
    #[cfg(target_os = "linux")]
    fn the_kernel_forgets_when_it_should() {
        let mut timing = quick();
        timing.kernel_missing_memory = Duration::ZERO;
        let mounted = Mounted::new(timing);
        let check = || {
            assert!(fs::metadata(mounted.path("playlists/Mix")).is_ok());
            assert!(fs::metadata(mounted.path("playlists/Other")).is_err());
        };
        check();
        let asked = mounted.setup.core.stats.get("getattr");
        check();
        let folder = mounted.setup.core.stats.get("getattr") - asked;
        // Two lookups and one look at the attributes, and then two lookups.
        assert_eq!(folder, 5);
    }

    #[test]
    fn a_track_survives_a_refresh() {
        // The kernel finds the file by its number, so nothing loads its folder first.
        for kernel_memory in [Duration::ZERO, Duration::from_secs(60)] {
            let mut timing = quick();
            timing.kernel_memory = kernel_memory;
            let mounted = Mounted::new(timing);
            let path = mounted.path("playlists/Mix/Artist - One.m4a");
            let file = File::open(&path).unwrap();
            mounted.setup.trigger(Trigger::Refresh);
            assert!(!mounted.setup.core.load().unwrap());
            assert!(file.metadata().unwrap().is_file());
            assert_eq!(fs::read(&path).unwrap().len(), 5000);
        }
    }

    #[test]
    fn an_open_track_goes_on_when_its_folder_is_gone() {
        let mounted = Mounted::new(quick());
        let core = &mounted.setup.core;
        let data = audio(1_000_000, 1);
        mounted.setup.youtube.set_track("a1", "141", &data);
        let path = mounted.path("playlists/Mix/Artist - One.m4a");
        names(&mounted.path("playlists/Mix"));
        eventually("the download", || core.stats.get("precache_completed") >= 1);
        let mut file = File::open(&path).unwrap();
        let mut start = vec![0; 500_000];
        file.read_exact(&mut start).unwrap();
        mounted.setup.trigger(Trigger::Refresh);
        core.load().unwrap();
        mounted
            .setup
            .youtube
            .set_ytdlp("PL1", &["ERROR: no".into()]);
        assert!(fs::metadata(&path).is_err());
        let mut rest = Vec::new();
        file.read_to_end(&mut rest).unwrap();
        assert!([start, rest].concat() == data);
        assert_eq!(file.metadata().unwrap().len(), 1_000_000);
        // Another file is still looked up.
        assert!(fs::metadata(mounted.path("playlists")).unwrap().is_dir());
    }

    #[test]
    fn a_track_that_was_listed_too_small_is_read_completely() {
        let mut timing = quick();
        timing.kernel_memory = Duration::from_secs(60);
        let setup = setup(timing);
        // Without a duration, there is only a guess.
        setup
            .youtube
            .set_playlist("PL1", &[("a1", "One", "Artist", 0)]);
        let data = audio(3_000_000, 1);
        setup.youtube.set_track("a1", "141", &data);
        let mounted = Mounted::with(setup);
        let core = &mounted.setup.core;
        let path = mounted.path("playlists/Mix/Artist - One.m4a");
        assert_eq!(fs::metadata(&path).unwrap().len(), 1024 * 1024);
        names(&mounted.path("playlists/Mix"));
        eventually("the download", || core.stats.get("precache_completed") == 1);
        let mut read = Vec::new();
        File::open(&path).unwrap().read_to_end(&mut read).unwrap();
        assert_eq!(read.len(), data.len());
        assert!(read == data);
    }

    #[test]
    #[cfg(target_os = "linux")]
    fn a_track_that_the_kernel_remembers_can_be_gone() {
        let mut timing = quick();
        timing.kernel_memory = Duration::from_secs(60);
        let mounted = Mounted::new(timing);
        let path = mounted.path("playlists/Mix/Artist - One.m4a");
        assert!(fs::metadata(&path).is_ok());
        let library = &mounted.setup.core.library;
        library.mark_unavailable("a1", "/playlists/Mix/Artist - One.m4a", "gone");
        assert!(fs::metadata(&path).is_ok());
        assert_eq!(File::open(&path).unwrap_err().kind(), ErrorKind::NotFound);
    }

    #[test]
    fn a_track_plays_to_its_end_when_another_one_takes_its_name() {
        // Long enough for the kernel to believe what it was told until the read.
        let memory = Duration::from_millis(500);
        let mut timing = quick();
        timing.kernel_memory = memory;
        let mounted = Mounted::new(timing);
        let core = &mounted.setup.core;
        let youtube = &mounted.setup.youtube;
        let data = audio(3_000_000, 1);
        youtube.set_track("a1", "141", &data);
        let (folder, path) = ("playlists/Mix", "playlists/Mix/Artist - One.m4a");
        let (folder, path) = (mounted.path(folder), mounted.path(path));
        let size = || fs::metadata(&path).unwrap().len();
        names(&folder);
        eventually("the first download", || mounted.setup.is_downloaded("a1"));
        eventually("the right size", || size() == 3_000_000);
        let mut file = File::open(&path).unwrap();
        let mut start = vec![0; 500_000];
        file.read_exact(&mut start).unwrap();

        let small = audio(1_000_000, 2);
        youtube.set_track("b1", "141", &small);
        youtube.set_playlist("PL1", &[("b1", "One", "Artist", 61)]);
        let mix = core.library.folder("/playlists/Mix").unwrap();
        core.library.refresh(&mix).unwrap();
        names(&folder);
        eventually("the second download", || mounted.setup.is_downloaded("b1"));
        std::thread::sleep(memory);
        // Anyone who looks at the path must not cut the file that plays.
        assert_eq!(size(), 3_000_000);
        let mut rest = Vec::new();
        file.read_to_end(&mut rest).unwrap();
        assert!([start, rest].concat() == data);
        drop(file);
        eventually("the new track", || size() == 1_000_000);
        assert!(fs::read(&path).unwrap() == small);
    }

    /// Such a handle names a file without opening it, so the kernel asks about the path.
    #[test]
    #[cfg(target_os = "linux")]
    fn a_track_can_be_asked_about_after_its_folder_is_gone() {
        use std::os::unix::fs::OpenOptionsExt;
        let mounted = Mounted::new(quick());
        let core = &mounted.setup.core;
        let mut options = fs::OpenOptions::new();
        options.read(true).custom_flags(nix::libc::O_PATH);
        let path = mounted.path("playlists/Mix/Artist - One.m4a");
        let file = options.open(path).unwrap();
        mounted.setup.trigger(Trigger::Refresh);
        core.load().unwrap();
        assert!(core.library.peek("/playlists/Mix").is_none());
        assert!(file.metadata().unwrap().is_file());
        assert!(core.library.peek("/playlists/Mix").is_some());
        let path = "/playlists/Mix/Artist - One.m4a";
        core.library.mark_unavailable("a1", path, "gone");
        assert_eq!(file.metadata().unwrap_err().kind(), ErrorKind::NotFound);
    }

    #[test]
    fn a_name_that_is_not_text_is_missing() {
        use std::os::unix::ffi::OsStrExt;
        let mounted = Mounted::new(quick());
        let path = mounted.path("playlists").join(OsStr::from_bytes(b"\xff"));
        assert_eq!(fs::metadata(path).unwrap_err().kind(), ErrorKind::NotFound);
    }

    #[test]
    fn a_folder_that_cannot_load_gives_an_error() {
        let setup = setup(quick());
        setup.youtube.set_ytdlp("PL1", &["ERROR: no".into()]);
        let mounted = Mounted::with(setup);
        let code = |error: std::io::Error| error.raw_os_error();
        let expected = Some(nix::errno::Errno::EIO as i32);
        // A Mac opens every folder, and fails when it reads it.
        let folder = fs::read_dir(mounted.path("playlists/Mix"));
        let entry = folder.and_then(|mut folder| folder.next().unwrap());
        assert_eq!(entry.err().and_then(code), expected);
        let track = fs::metadata(mounted.path("playlists/Mix/Artist - One.m4a"));
        assert_eq!(track.err().and_then(code), expected);
    }

    /// On a Mac, an open track has its first part already.
    #[test]
    #[cfg(target_os = "linux")]
    fn a_track_that_dies_while_it_is_open_is_gone() {
        let mounted = Mounted::new(quick());
        let path = mounted.path("playlists/Mix/Artist - One.m4a");
        let file = File::open(&path).unwrap();
        let library = &mounted.setup.core.library;
        library.mark_unavailable("a1", "/playlists/Mix/Artist - One.m4a", "gone");
        let code = |error: std::io::Error| error.raw_os_error();
        let expected = Some(nix::errno::Errno::ENOENT as i32);
        assert!(file.metadata().is_ok());
        assert_eq!(fs::metadata(&path).err().and_then(code), expected);
        assert_eq!(file.read_at(&mut [0], 0).err().and_then(code), expected);
        assert_eq!(File::open(&path).err().and_then(code), expected);
    }

    #[test]
    fn nothing_can_be_changed() {
        let mounted = Mounted::new(quick());
        let track = mounted.path("playlists/Mix/Artist - One.m4a");
        let read_only = Some(nix::errno::Errno::EROFS as i32);
        assert_eq!(
            fs::remove_file(&track).unwrap_err().raw_os_error(),
            read_only
        );
        let written = fs::write(mounted.path("new"), "");
        assert_eq!(written.unwrap_err().raw_os_error(), read_only);
    }

    #[test]
    fn numbers_start_at_the_root_and_stay() {
        let mut inodes = Inodes::new();
        assert_eq!(inodes.number("/"), INodeNo(1));
        assert_eq!(inodes.number("/a"), INodeNo(2));
        assert_eq!(inodes.number("/b"), INodeNo(3));
        assert_eq!(inodes.number("/a"), INodeNo(2));
        assert_eq!(inodes.path(INodeNo(2)).as_deref(), Some("/a"));
        assert_eq!(inodes.path(INodeNo(0)), None);
        assert_eq!(inodes.path(INodeNo(4)), None);
    }

    #[test]
    fn closed_handles_are_forgotten() {
        let opened = Opened::new();
        let mut opened = lock(&opened);
        let (first, second) = (opened.add("a"), opened.add("b"));
        assert_ne!(first, second);
        assert_eq!(opened.remove(first).as_deref(), Some(&"a"));
        assert_eq!(opened.get(first), None);
        assert_eq!(opened.get(second).as_deref(), Some(&"b"));
        assert_ne!(opened.add("c"), first);
    }
}
