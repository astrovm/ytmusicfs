//! The mount table, programs on `PATH`, and paths typed by a person.

use std::ffi::{OsStr, OsString};
use std::io;
use std::os::unix::ffi::OsStringExt;
use std::os::unix::fs::PermissionsExt;
use std::path::{Component, Path, PathBuf};
use std::process::Command;

use anyhow::{Context, Result, bail};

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

/// Mount points of YTMusicFS in the kernel's mount table, oldest first.
pub fn active_mounts(mountinfo: &Path) -> Vec<PathBuf> {
    std::fs::read_to_string(mountinfo)
        .unwrap_or_default()
        .lines()
        .filter_map(mount_point)
        .collect()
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

/// The program of `VERSION/files/bin` in the newest version, also when that is another one: an
/// update can happen while this one runs.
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

pub fn unmount_program(path: &OsStr) -> Option<PathBuf> {
    which("fusermount3", path).or_else(|| which("fusermount", path))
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

pub fn unmount(program: &Path, mount_point: &Path) -> Result<()> {
    run(Command::new(program).arg("-u").arg(mount_point))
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
        assert_eq!(unmount_program(path), None);
        program(&folder.path().join("fusermount"), "#!/bin/sh\n");
        assert_eq!(
            unmount_program(path),
            Some(folder.path().join("fusermount"))
        );
        program(&folder.path().join("fusermount3"), "#!/bin/sh\n");
        assert_eq!(
            unmount_program(path),
            Some(folder.path().join("fusermount3"))
        );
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
        assert_eq!(active_mounts(&table), [Path::new("/home/me/My Music")]);
        assert!(active_mounts(&folder.path().join("missing")).is_empty());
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
        // It was updated while it runs.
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
        let program = unmount_program(youtube.programs().as_os_str()).unwrap();
        unmount(&program, Path::new("/my music")).unwrap();
        assert_eq!(youtube.calls(), ["fusermount3 -u /my music"]);
        youtube.fail_program("fusermount3", "busy");
        let error = unmount(&program, Path::new("/my music")).unwrap_err();
        assert_eq!(error.to_string(), "busy");
    }
}
