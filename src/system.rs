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
fn mount_point(line: &str) -> Option<PathBuf> {
    let (mount, filesystem) = line.split_once(" - ")?;
    let mut filesystem = filesystem.split(' ');
    let (kind, source) = (filesystem.next()?, filesystem.next()?);
    (kind.contains("ytmusicfs") || source.contains("ytmusicfs"))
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
             91 29 0:51 / /b ro - fuse.ytmusicfs none ro\n\
             bad line ytmusicfs\n\
             92 29 0:52 / /c ro - fuse\n",
        )
        .unwrap();
        assert_eq!(
            active_mounts(&table),
            [PathBuf::from("/home/me/My Music"), PathBuf::from("/b")]
        );
        assert!(active_mounts(&folder.path().join("missing")).is_empty());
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
