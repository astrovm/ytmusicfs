//! The mount table, programs on `PATH`, and paths typed by a person.

use std::ffi::{OsStr, OsString};
use std::io;
use std::os::unix::ffi::OsStringExt;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::UnixStream;
use std::path::{Component, Path, PathBuf};
use std::process::Command;

use anyhow::{Context, Result, bail};
use nix::errno::Errno;

/// The name by which macOS knows the app.
pub const APP: &str = "io.github.astrovm.YTMusicFS";

/// The first version that can mount a folder without a kernel extension.
const FIRST_MAC: u32 = 27;

/// What kind of computer this is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Platform {
    Linux,
    Mac,
}

impl Platform {
    /// The one that this program is for.
    pub const HERE: Self = if cfg!(target_os = "macos") {
        Self::Mac
    } else {
        Self::Linux
    };

    /// The mount table: a file on Linux, and a program that prints it on a Mac.
    pub const fn mounts(self) -> &'static str {
        match self {
            Self::Linux => "/proc/self/mountinfo",
            Self::Mac => "/sbin/mount",
        }
    }

    /// The file that tells the version of the system.
    pub const fn release(self) -> &'static str {
        match self {
            Self::Linux => "/etc/os-release",
            Self::Mac => "/System/Library/CoreServices/SystemVersion.plist",
        }
    }
}

/// The pages of macOS's settings that have a switch for this program. The window has a button for
/// each, and finds it by these words.
pub const FILES_AND_FOLDERS: &str = "System Settings > Privacy & Security > Files & Folders";
pub const FULL_DISK_ACCESS: &str = "System Settings > Privacy & Security > Full Disk Access";
pub const LOGIN_ITEMS: &str = "System Settings > General > Login Items & Extensions";

/// What macOS knows about apps, and what it keeps from this program. Tests use a pretend one.
#[derive(Clone, Copy, Debug)]
pub struct Privacy {
    /// Whether an app with this ID is there.
    pub has_app: fn(&str) -> bool,
    /// Whether this program may not look into a folder that is there.
    pub refuses: fn(&Path) -> bool,
    /// macOS then has the switches under the name of the terminal.
    pub in_terminal: bool,
}

/// Whether a terminal started this program. An app that a terminal opens gets the variables of
/// the terminal too, but this one has its own name.
pub fn in_terminal(variable: impl Fn(&str) -> Option<OsString>) -> bool {
    variable("TERM").is_some() && variable("__CFBundleIdentifier").is_none_or(|name| name != APP)
}

impl Privacy {
    /// Whose name the switches are under.
    pub const fn who(self) -> &'static str {
        if self.in_terminal {
            "your terminal"
        } else {
            "YTMusicFS"
        }
    }
}

pub fn refuses(folder: &Path) -> bool {
    std::fs::read_dir(folder).is_err_and(|error| is_refusal(&error))
}

/// Whether macOS refused it. Files that belong to someone else give another error.
fn is_refusal(error: &io::Error) -> bool {
    error.raw_os_error() == Some(Errno::EPERM as i32)
}

#[cfg(target_os = "macos")]
pub fn has_app(id: &str) -> bool {
    let id = objc2_foundation::NSString::from_str(id);
    let apps = objc2_app_kit::NSWorkspace::sharedWorkspace();
    apps.URLForApplicationWithBundleIdentifier(&id).is_some()
}

/// Only macOS has a list of its apps.
#[cfg(not(target_os = "macos"))]
pub const fn has_app(_: &str) -> bool {
    false
}

/// Finds a program the way a shell does.
pub fn which(program: &str, path: &OsStr) -> Option<PathBuf> {
    std::env::split_paths(path)
        .map(|folder| folder.join(program))
        .find(|candidate| is_program(candidate))
}

fn is_program(path: &Path) -> bool {
    std::fs::metadata(path)
        .is_ok_and(|metadata| metadata.is_file() && metadata.permissions().mode() & 0o111 != 0)
}

/// The mount table. `mounts` is what [`Platform::mounts`] says.
fn mount_table(platform: Platform, mounts: &Path) -> String {
    let table = match platform {
        Platform::Linux => std::fs::read(mounts),
        Platform::Mac => Command::new(mounts).output().map(|output| output.stdout),
    };
    String::from_utf8_lossy(&table.unwrap_or_default()).into_owned()
}

/// Mount points of YTMusicFS in the mount table, oldest first.
pub fn active_mounts(platform: Platform, mounts: &Path) -> Vec<PathBuf> {
    let read = match platform {
        Platform::Linux => mount_point,
        Platform::Mac => |line: &str| Some(mount_of_mac(line)?.1),
    };
    let table = mount_table(platform, mounts);
    table.lines().filter_map(read).collect()
}

/// Whether the program of an active mount answers. On a Mac, a mount can stay without it for a
/// while. When it crashed, its socket is still there and refuses this.
pub fn reach(platform: Platform, mounts: &Path, mount_point: &Path) -> io::Result<()> {
    if platform == Platform::Linux {
        return Ok(());
    }
    let table = mount_table(platform, mounts);
    let mut mounts = table.lines().rev().filter_map(mount_of_mac);
    let mount = mounts.find(|(_, path)| path == mount_point);
    let (socket, _) = mount.ok_or(io::ErrorKind::NotFound)?;
    UnixStream::connect(socket).map(drop)
}

/// The socket of the program and the mount point, from a line such as
/// `</tmp/fuser-1/nfs>:/ytmusicfs on /Users/me/Music (nfs, ...)`.
fn mount_of_mac(line: &str) -> Option<(PathBuf, PathBuf)> {
    let (socket, mount) = line.strip_prefix('<')?.split_once(">:/ytmusicfs on ")?;
    let (path, _) = mount.rsplit_once(" (nfs, ")?;
    Some((socket.into(), path.into()))
}

/// The mount point of a `mountinfo` line, when it is one of ours.
///
/// An AppImage mounts itself too, with its file name as the source and in the kind, such as
/// `fuse.ytmusicfs`. So only both together tell that it is a library.
fn mount_point(line: &str) -> Option<PathBuf> {
    let (mount, filesystem) = line.split_once(" - ")?;
    filesystem
        .starts_with("fuse ytmusicfs ")
        .then(|| mount.split(' ').nth(4).map(unescape))
        .flatten()
}

/// The kernel writes spaces, tabs, newlines and backslashes as three octal digits.
fn unescape(text: &str) -> PathBuf {
    let mut bytes = Vec::with_capacity(text.len());
    let mut rest = text.as_bytes();
    while let Some((&first, after)) = rest.split_first() {
        let code = after
            .get(..3)
            .filter(|_| first == b'\\')
            .and_then(|digits| std::str::from_utf8(digits).ok())
            .and_then(|digits| u8::from_str_radix(digits, 8).ok());
        bytes.push(code.unwrap_or(first));
        rest = after.get(3..).filter(|_| code.is_some()).unwrap_or(after);
    }
    PathBuf::from(OsString::from_vec(bytes))
}

/// Where this program will still be after a restart or an update, for a systemd service.
///
/// An AppImage runs from a folder, `APPDIR`, that goes away when it ends. The file that stays is
/// `APPIMAGE`. Programs started from another AppImage see its variables, so the folder must match.
/// Each version of a Flatpak has a folder of its own, next to the link `active` to the newest one.
pub fn lasting_program(program: &Path, appdir: Option<&Path>, appimage: Option<&Path>) -> PathBuf {
    if let (Some(appdir), Some(appimage)) = (appdir, appimage) {
        // The kernel tells the path of a program without links, but `/tmp` can be one.
        let resolved = appdir.canonicalize();
        if program.starts_with(resolved.as_deref().unwrap_or(appdir)) {
            return appimage.to_owned();
        }
    }
    newest_version(program).unwrap_or_else(|| program.to_owned())
}

/// The program of `VERSION/files/bin` in the newest version.
fn newest_version(program: &Path) -> Option<PathBuf> {
    let files = program.ancestors().nth(2)?;
    let version = files.parent().filter(|_| files.ends_with("files"))?;
    let active = version.with_file_name("active");
    let newest = active.join(program.strip_prefix(version).ok()?);
    newest.exists().then_some(newest)
}

/// Makes a typed path absolute, with `~` and symbolic links resolved.
///
/// The last part is kept as it is when the kernel cannot look at it, as with a mount whose
/// process is gone.
pub fn resolve(path: &Path, home: &Path, current: &Path) -> PathBuf {
    let path = match path.strip_prefix("~") {
        Ok(rest) => home.join(rest),
        Err(_) => current.join(path),
    };
    let mut clean = PathBuf::new();
    for part in path.components() {
        match part {
            Component::ParentDir => {
                clean = clean.canonicalize().unwrap_or(clean);
                clean.pop();
            }
            part => clean.push(part),
        }
    }
    if let Ok(real) = clean.canonicalize() {
        return real;
    }
    match (clean.parent().map(Path::canonicalize), clean.file_name()) {
        (Some(Ok(parent)), Some(name)) => parent.join(name),
        _ => clean,
    }
}

pub fn unmount_program(platform: Platform, path: &OsStr) -> Option<PathBuf> {
    match platform {
        Platform::Linux => which("fusermount3", path).or_else(|| which("fusermount", path)),
        Platform::Mac => which("umount", path),
    }
}

/// Whether macOS can mount a folder, from the file that tells its version.
pub fn is_new_mac(release: &str) -> bool {
    let version = release.split_once("<key>ProductVersion</key>");
    let version = version.and_then(|(_, rest)| rest.split_once("<string>"));
    let version = version.and_then(|(_, rest)| rest.split(['.', '<']).next());
    let version = version.and_then(|version| version.parse::<u32>().ok());
    version.is_some_and(|version| version >= FIRST_MAC)
}

/// How to install FUSE on the distribution that an `os-release` file describes.
pub fn fuse_install_command(os_release: &str) -> Option<&'static str> {
    let value = |key| {
        let line = os_release.lines().find_map(|line| line.strip_prefix(key));
        line.unwrap_or_default().trim_matches(['"', '\''])
    };
    // The distribution itself, then the ones it is based on.
    let mut names = value("ID=").split(' ').chain(value("ID_LIKE=").split(' '));
    names.find_map(|name| match name {
        "debian" | "ubuntu" => Some("sudo apt install fuse3"),
        "fedora" | "rhel" => Some("sudo dnf install fuse3"),
        "arch" => Some("sudo pacman -S fuse3"),
        "suse" | "opensuse" => Some("sudo zypper install fuse3"),
        "alpine" => Some("sudo apk add fuse3"),
        _ => None,
    })
}

/// Unmounts with what [`unmount_program`] found. macOS asks the program of the mount first, and
/// waits for minutes when it `is_dead`.
pub fn unmount(
    platform: Platform,
    program: &Path,
    mount_point: &Path,
    is_dead: bool,
) -> Result<()> {
    let option = match platform {
        Platform::Linux => Some("-u"),
        Platform::Mac => is_dead.then_some("-f"),
    };
    run(Command::new(program).args(option).arg(mount_point))
}

/// Runs a helper program and turns its complaint into the error message.
pub fn run(command: &mut Command) -> Result<()> {
    let output = command.output().map_err(|error| match error.kind() {
        io::ErrorKind::NotFound => anyhow::anyhow!("program not found"),
        _ => error.into(),
    });
    let output = output.with_context(|| command.get_program().to_string_lossy().into_owned())?;
    if !output.status.success() {
        let complaint = String::from_utf8_lossy(&output.stderr);
        match complaint.trim() {
            "" => bail!("{}", output.status),
            complaint => bail!("{complaint}"),
        }
    }
    Ok(())
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use super::*;
    use std::os::unix::fs::symlink;

    fn program(path: &Path, script: &str) {
        std::fs::write(path, script).unwrap();
        std::fs::set_permissions(path, PermissionsExt::from_mode(0o755)).unwrap();
    }

    #[test]
    fn which_needs_an_executable_file() {
        let folder = tempfile::tempdir().unwrap();
        let (first, second) = (folder.path().join("a"), folder.path().join("b"));
        std::fs::create_dir_all(first.join("tool")).unwrap();
        std::fs::create_dir(&second).unwrap();
        std::fs::write(second.join("tool"), "").unwrap();
        let path = std::env::join_paths([&first, &second]).unwrap();
        assert_eq!(which("tool", &path), None);
        program(&second.join("tool"), "#!/bin/sh\n");
        assert_eq!(which("tool", &path), Some(second.join("tool")));
    }

    #[test]
    fn this_computer_says_what_it_is() {
        let release = std::fs::read_to_string(Platform::HERE.release()).unwrap();
        let name = if cfg!(target_os = "macos") {
            "macOS"
        } else {
            "ID="
        };
        assert!(release.contains(name), "{release}");
        assert!(Path::new(Platform::HERE.mounts()).exists());
        assert_ne!(Platform::Linux.mounts(), Platform::Mac.mounts());
        assert_ne!(Platform::Linux.release(), Platform::Mac.release());
    }

    #[test]
    fn a_folder_can_be_closed_to_this_program() {
        let folder = tempfile::tempdir().unwrap();
        assert!(!refuses(folder.path()));
        assert!(!refuses(&folder.path().join("missing")));
        // No setting of macOS opens what belongs to someone else.
        let closed = folder.path().join("closed");
        std::fs::create_dir(&closed).unwrap();
        std::fs::set_permissions(&closed, PermissionsExt::from_mode(0o000)).unwrap();
        let answer = std::thread::spawn(move || {
            // In a container, tests have all rights. This thread gives them up.
            #[cfg(target_os = "linux")]
            nix::unistd::setfsuid(nix::unistd::Uid::from_raw(65_534));
            let error = std::fs::read_dir(&closed).unwrap_err();
            (refuses(&closed), error.kind(), is_refusal(&error))
        });
        let denied = (false, io::ErrorKind::PermissionDenied, false);
        assert_eq!(answer.join().unwrap(), denied);
        assert!(is_refusal(&Errno::EPERM.into()));
    }

    /// Starts this test again in a sandbox that refuses the folder, as the settings of macOS do.
    #[cfg(target_os = "macos")]
    #[test]
    fn a_mac_can_refuse_a_folder() {
        const REFUSED: &str = "YTMUSICFS_TEST_REFUSED";
        if let Some(folder) = std::env::var_os(REFUSED) {
            assert!(refuses(Path::new(&folder)));
            return;
        }
        let folder = tempfile::tempdir().unwrap();
        let path = folder.path().canonicalize().unwrap();
        let closed = path.display();
        let rules =
            format!(r#"(version 1) (allow default) (deny file-read-data (subpath "{closed}"))"#);
        let status = std::process::Command::new("sandbox-exec")
            .args(["-p", &rules])
            .arg(std::env::current_exe().unwrap())
            .args(["--exact", "system::tests::a_mac_can_refuse_a_folder"])
            .env(REFUSED, &path)
            .status();
        assert!(status.unwrap().success());
    }

    #[test]
    fn an_app_that_a_terminal_opens_is_not_the_terminal() {
        let terminal = ("TERM", "xterm-256color");
        let name = |name| ("__CFBundleIdentifier", name);
        for (variables, expected) in [
            (vec![], false),
            (vec![name(APP)], false),
            (vec![terminal], true),
            (vec![terminal, name("com.apple.Terminal")], true),
            (vec![terminal, name(APP)], false),
        ] {
            let find = |wanted: &str| {
                let found = variables.iter().find(|(name, _)| *name == wanted);
                found.map(|(_, value)| (*value).into())
            };
            assert_eq!(in_terminal(find), expected, "{variables:?}");
        }
    }

    #[test]
    fn only_a_mac_knows_its_apps() {
        assert_eq!(has_app("com.apple.Safari"), cfg!(target_os = "macos"));
        assert!(!has_app("io.github.astrovm.missing"));
    }

    #[test]
    fn each_distribution_has_its_own_command_for_fuse() {
        for (os_release, command) in [
            ("NAME=x\nID=debian\n", Some("sudo apt install fuse3")),
            (
                "ID_LIKE=\"ubuntu debian\"\nID=linuxmint\n",
                Some("sudo apt install fuse3"),
            ),
            ("ID=fedora", Some("sudo dnf install fuse3")),
            (
                "ID='rocky'\nID_LIKE='rhel centos fedora'",
                Some("sudo dnf install fuse3"),
            ),
            ("ID=arch", Some("sudo pacman -S fuse3")),
            (
                "ID=\"opensuse-tumbleweed\"\nID_LIKE=\"opensuse suse\"",
                Some("sudo zypper install fuse3"),
            ),
            ("ID=sles\nID_LIKE=suse", Some("sudo zypper install fuse3")),
            ("ID=alpine", Some("sudo apk add fuse3")),
            ("ID=nixos", None),
            ("", None),
        ] {
            assert_eq!(fuse_install_command(os_release), command, "{os_release}");
        }
    }

    #[test]
    fn unmount_program_prefers_fuse_3() {
        let folder = tempfile::tempdir().unwrap();
        let path = folder.path().as_os_str();
        let found = || unmount_program(Platform::Linux, path);
        assert_eq!(found(), None);
        for name in ["fusermount", "fusermount3"] {
            program(&folder.path().join(name), "#!/bin/sh\n");
            assert_eq!(found(), Some(folder.path().join(name)));
        }
    }

    #[test]
    fn active_mounts_reads_the_kernel_table() {
        let folder = tempfile::tempdir().unwrap();
        let table = folder.path().join("mountinfo");
        std::fs::write(
            &table,
            "36 35 98:0 /ytmusicfs /mnt rw,noatime master:1 - ext3 /dev/root rw\n\
             90 29 0:50 / /home/me/My\\040Music ro,nosuid shared:5 - fuse ytmusicfs ro,user_id=1\n\
             91 29 0:51 / /tmp/.mount_ytmusiA ro - fuse.ytmusicfs.AppImage ytmusicfs.AppImage ro\n\
             91 29 0:51 / /tmp/.mount_ytmusiB ro - fuse.ytmusicfs ytmusicfs ro\n\
             91 29 0:51 / /tmp/.mount_ytmusiC ro - fuse ytmusicfs.AppImage ro\n\
             bad line ytmusicfs\n\
             92 29 0:52 / /c ro - fuse\n",
        )
        .unwrap();
        let mounts = |table: &Path| active_mounts(Platform::Linux, table);
        assert_eq!(mounts(&table), [Path::new("/home/me/My Music")]);
        assert!(mounts(&folder.path().join("missing")).is_empty());
    }

    #[test]
    fn a_service_starts_the_appimage_and_not_the_folder_it_runs_from() {
        let lasting = |program: &str, appdir: Option<&str>, appimage: Option<&str>| {
            lasting_program(
                Path::new(program),
                appdir.map(Path::new),
                appimage.map(Path::new),
            )
        };
        let (folder, file) = (Some("/tmp/.mount_a"), Some("/apps/YTMusicFS.AppImage"));
        let inside = "/tmp/.mount_a/usr/bin/ytmusicfs";
        assert_eq!(
            lasting(inside, folder, file),
            Path::new("/apps/YTMusicFS.AppImage")
        );
        // Started from a terminal that is another AppImage.
        let outside = "/usr/bin/ytmusicfs";
        assert_eq!(lasting(outside, folder, file), Path::new(outside));
        for (appdir, appimage) in [(folder, None), (None, file), (None, None)] {
            assert_eq!(lasting(inside, appdir, appimage), Path::new(inside));
        }
    }

    #[test]
    fn the_folder_of_an_appimage_can_be_behind_a_link() {
        let folder = tempfile::tempdir().unwrap();
        let real = folder.path().canonicalize().unwrap().join("real");
        std::fs::create_dir_all(real.join("mount")).unwrap();
        symlink(&real, folder.path().join("tmp")).unwrap();
        let appimage = Path::new("/apps/YTMusicFS.AppImage");
        assert_eq!(
            lasting_program(
                &real.join("mount/usr/bin/ytmusicfs"),
                Some(&folder.path().join("tmp/mount")),
                Some(appimage)
            ),
            appimage
        );
    }

    #[test]
    fn a_service_follows_the_updates_of_a_flatpak() {
        let folder = tempfile::tempdir().unwrap();
        let versions = folder.path().canonicalize().unwrap();
        let program = |version: &str| versions.join(version).join("files/bin/ytmusicfs");
        for version in ["one", "two"] {
            std::fs::create_dir_all(versions.join(version).join("files/bin")).unwrap();
            std::fs::write(program(version), "").unwrap();
        }
        let lasting = |version: &str| lasting_program(&program(version), None, None);
        assert_eq!(lasting("two"), program("two"));
        symlink("two", versions.join("active")).unwrap();
        assert_eq!(lasting("two"), program("active"));
        // The link is what will be there later, also for another version.
        assert_eq!(lasting("one"), program("active"));
        std::fs::remove_file(program("two")).unwrap();
        assert_eq!(lasting("one"), program("one"));
        // A folder that only looks similar.
        let other = versions.join("one/other/bin/ytmusicfs");
        std::fs::create_dir_all(versions.join("two/other/bin")).unwrap();
        std::fs::write(versions.join("two/other/bin/ytmusicfs"), "").unwrap();
        assert_eq!(lasting_program(&other, None, None), other);
    }

    #[test]
    fn unescape_reads_octal_codes_only() {
        for (text, expected) in [
            ("/a\\040b\\134c", "/a b\\c"),
            ("/tab\\011", "/tab\t"),
            ("/plain\\", "/plain\\"),
            ("/a\\09x", "/a\\09x"),
            ("/1234", "/1234"),
        ] {
            assert_eq!(unescape(text), PathBuf::from(expected));
        }
    }

    #[test]
    fn resolve_expands_home_links_and_parents() {
        let folder = tempfile::tempdir().unwrap();
        let root = folder.path().canonicalize().unwrap();
        std::fs::create_dir_all(root.join("real/inner")).unwrap();
        symlink(root.join("real/inner"), root.join("link")).unwrap();
        let resolved = |path: &str| resolve(Path::new(path), &root, &root.join("real"));
        assert_eq!(resolved("~"), root);
        assert_eq!(resolved("~/link"), root.join("real/inner"));
        assert_eq!(resolved("inner"), root.join("real/inner"));
        assert_eq!(resolved("~/link/new"), root.join("real/inner/new"));
        assert_eq!(resolved("~/link/../new"), root.join("real/new"));
        assert_eq!(resolved("~/no/such/folder"), root.join("no/such/folder"));
        assert_eq!(resolved("/"), Path::new("/"));
    }

    #[test]
    fn run_reports_the_programs_own_words() {
        let result = |script: &str| {
            let result = run(Command::new("/bin/sh").args(["-c", script]));
            result.map_err(|error| format!("{error:#}"))
        };
        assert_eq!(result("echo ignored"), Ok(()));
        assert_eq!(result("echo ' busy ' >&2; exit 1"), Err("busy".into()));
        assert_eq!(result("exit 3"), Err("exit status: 3".into()));
        let missing = run(&mut Command::new("/no/such/tool")).unwrap_err();
        assert_eq!(format!("{missing:#}"), "/no/such/tool: program not found");
        let folder = run(&mut Command::new("/")).unwrap_err();
        assert!(format!("{folder:#}").contains("Permission denied"));
    }

    #[test]
    fn unmount_names_the_mount_point() {
        let youtube = fake_youtube::YouTube::new();
        youtube.add_program("fusermount3");
        let program = unmount_program(Platform::Linux, youtube.programs().as_os_str()).unwrap();
        let unmount = || unmount(Platform::Linux, &program, Path::new("/my music"), true);
        unmount().unwrap();
        assert_eq!(youtube.calls(), ["fusermount3 -u /my music"]);
        youtube.fail_program("fusermount3", "busy");
        let error = unmount().unwrap_err();
        assert_eq!(error.to_string(), "busy");
    }
}
