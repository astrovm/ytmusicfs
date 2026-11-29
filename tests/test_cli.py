import argparse
import configparser
import logging
import os
import runpy
import sqlite3
import subprocess
import sys
import warnings
from contextlib import closing
from pathlib import Path
from unittest.mock import Mock, call, patch

import pytest

from ytmusicfs import __version__, cli
from ytmusicfs.cache import CacheManager
from ytmusicfs.cli import (
    CacheCommandHandler,
    ConfigCommandHandler,
    DoctorCommandHandler,
    LogsCommandHandler,
    MountCommandHandler,
    MountInspector,
    RepairCommandHandler,
    ServiceCommandHandler,
    StatusCommandHandler,
    UnmountCommandHandler,
    main,
    mount_filesystem,
    positive_int,
    setup_logging,
)
from ytmusicfs.config import ConfigManager
from ytmusicfs.dependencies import RepairDependencies
from ytmusicfs.repair import LikedSongRepair
from ytmusicfs.thread_manager import ThreadManager


@pytest.fixture(autouse=True)
def config_dirs(tmp_path, monkeypatch):
    monkeypatch.setattr(ConfigManager, "DEFAULT_CONFIG_DIR", tmp_path / "config")
    monkeypatch.setattr(ConfigManager, "DEFAULT_CACHE_DIR", tmp_path / "cache-default")
    monkeypatch.setattr("ytmusicfs.cli.LOG_DIR", tmp_path / "logs")
    monkeypatch.setattr("ytmusicfs.cli.LOG_FILE", tmp_path / "logs" / "ytmusicfs.log")


@pytest.fixture(autouse=True)
def restore_root_logging():
    root = logging.getLogger()
    saved_handlers = list(root.handlers)
    saved_level = root.level
    yield root
    for handler in list(root.handlers):
        if handler not in saved_handlers:
            root.removeHandler(handler)
            handler.close()
    for handler in saved_handlers:
        if handler not in root.handlers:
            root.addHandler(handler)
    root.setLevel(saved_level)


def make_mount_args(tmp_path, mount_point=None, browser=None):
    return argparse.Namespace(
        mount_point=mount_point,
        browser=browser,
        cache_dir=str(tmp_path / "cache"),
        foreground=True,
        debug=False,
    )


def make_unmount_args(tmp_path, mount_point=None):
    return argparse.Namespace(
        mount_point=mount_point,
        cache_dir=str(tmp_path / "cache"),
        debug=False,
    )


def make_command_args(tmp_path, **kwargs):
    defaults = {
        "cache_dir": str(tmp_path / "cache"),
        "debug": False,
    }
    defaults.update(kwargs)
    return argparse.Namespace(**defaults)


def _init_cache_db(cache_dir: Path) -> None:
    """Create a minimal valid cache database for CLI tests."""
    db_path = cache_dir / "cache.db"
    with closing(sqlite3.connect(str(db_path))) as conn, conn:
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute(
            "CREATE TABLE cache_entries (key TEXT PRIMARY KEY, entry TEXT, entry_type TEXT, metadata TEXT)"
        )
        conn.execute(
            "CREATE TABLE hash_mappings (hashed_key TEXT PRIMARY KEY, original_path TEXT)"
        )
        conn.execute(
            "CREATE TABLE refresh_tracker (key TEXT PRIMARY KEY, last_refresh REAL, status TEXT)"
        )
        conn.execute(
            "CREATE TABLE repair_notifications (id INTEGER PRIMARY KEY, timestamp REAL, repair_data TEXT)"
        )
        conn.commit()


@pytest.mark.parametrize(
    "handler_class",
    [
        MountCommandHandler,
        UnmountCommandHandler,
        StatusCommandHandler,
        ConfigCommandHandler,
        DoctorCommandHandler,
        CacheCommandHandler,
        RepairCommandHandler,
        LogsCommandHandler,
        ServiceCommandHandler,
    ],
)
def test_command_uses_its_own_arguments_and_logger(handler_class, tmp_path):
    args = make_command_args(tmp_path)
    logger = logging.getLogger(f"test.cli.{handler_class.__name__}")

    command = handler_class(args, logger)

    assert command.args is args
    assert command.logger is logger
    if hasattr(command, "config"):
        assert command.config.logger is logger
        if handler_class is not ServiceCommandHandler:
            assert command.config.cache_dir == Path(args.cache_dir)


class TestPositiveInt:
    @pytest.mark.parametrize("value", ["0", "-5"])
    def test_positive_int_rejects_nonpositive_values(self, value):
        with pytest.raises(argparse.ArgumentTypeError):
            positive_int(value)

    @pytest.mark.parametrize("value", [1, 7])
    def test_positive_int_returns_parsed_value(self, value):
        assert positive_int(str(value)) == value


class TestSetupLogging:
    def test_setup_logging_adds_file_handler_in_background_mode(
        self, tmp_path, restore_root_logging
    ):
        args = argparse.Namespace(debug=True, foreground=False)

        logger = setup_logging(args)

        assert logger.name == "YTMusicFS"
        assert restore_root_logging.level == logging.DEBUG
        file_handlers = [
            h
            for h in restore_root_logging.handlers
            if isinstance(h, logging.FileHandler)
        ]
        assert len(file_handlers) == 1
        assert (
            Path(file_handlers[0].baseFilename) == tmp_path / "logs" / "ytmusicfs.log"
        )

    def test_setup_logging_skips_file_handler_in_foreground(
        self, tmp_path, restore_root_logging
    ):
        args = argparse.Namespace(debug=False, foreground=True)

        setup_logging(args)

        assert restore_root_logging.level == logging.INFO
        assert not any(
            isinstance(h, logging.FileHandler) for h in restore_root_logging.handlers
        )
        assert not (tmp_path / "logs").exists()

    def test_followup_setup_replaces_handlers_and_writes_one_record(
        self, tmp_path, capsys
    ):
        args = argparse.Namespace(debug=False, foreground=False)
        setup_logging(args)
        logger = setup_logging(args)

        logger.debug("filtered fixture")
        logger.warning("visible fixture")

        out = capsys.readouterr()
        log = (tmp_path / "logs" / "ytmusicfs.log").read_text()
        assert out.err == ""
        assert out.out == log
        assert log.count("YTMusicFS - WARNING - visible fixture") == 1
        assert "filtered fixture" not in log

    def test_background_logging_creates_missing_parents_without_mount_flags(
        self, tmp_path, monkeypatch
    ):
        directory = tmp_path / "new" / "nested" / "logs"
        log_file = directory / "ytmusicfs.log"
        monkeypatch.setattr(cli, "LOG_DIR", directory)
        monkeypatch.setattr(cli, "LOG_FILE", log_file)

        logger = setup_logging(argparse.Namespace(debug=False))
        logger.warning("background fixture")

        line = log_file.read_text().rstrip()
        assert line.endswith(" - YTMusicFS - WARNING - background fixture")
        timestamp = line.removesuffix(" - YTMusicFS - WARNING - background fixture")
        assert len(timestamp) == len("2020-01-01 00:00:00,000")


class TestMountFilesystem:
    def test_mount_filesystem_delegates_to_filesystem_module(self):
        with patch("ytmusicfs.filesystem.mount_ytmusicfs") as mock_mount:
            mount_filesystem(
                mount_point="/mnt/music",
                cache_dir="/tmp/cache",
                foreground=False,
                browser="brave",
            )

        mock_mount.assert_called_once_with(
            mount_point="/mnt/music",
            cache_dir="/tmp/cache",
            foreground=False,
            browser="brave",
        )


class TestMountCommandHandler:
    @pytest.mark.parametrize("missing", ["mount_point", "browser"])
    def test_mount_needs_both_required_settings(self, tmp_path, missing):
        args = make_mount_args(
            tmp_path, mount_point=str(tmp_path / "music"), browser="brave"
        )
        setattr(args, missing, None)

        with patch("ytmusicfs.cli.mount_filesystem") as mount:
            assert MountCommandHandler(args, logging.getLogger("test")).execute() == 1

        mount.assert_not_called()

    @pytest.mark.parametrize("exists", [True, False])
    @patch("ytmusicfs.cli.MountInspector.find_active_mount_point", return_value=None)
    @patch("ytmusicfs.cli.mount_filesystem")
    def test_mount_saves_last_settings_and_active_state(
        self, mock_mount, mock_active_mount, tmp_path, exists
    ):
        mount_point = tmp_path / "nested" / "music"
        if exists:
            mount_point.mkdir(parents=True)
        args = make_mount_args(tmp_path, mount_point=str(mount_point), browser="brave")

        result = MountCommandHandler(args, logging.getLogger("test")).execute()

        config = ConfigManager(cache_dir=str(tmp_path / "cache"))
        assert result == 0
        assert config.load_user_config()["last_mount_point"] == str(
            mount_point.resolve()
        )
        assert config.load_user_config()["last_browser"] == "brave"
        assert mount_point.is_dir()
        assert config.load_mount_state() == {
            "mount_point": str(mount_point.resolve()),
            "browser": "brave",
            "pid": os.getpid(),
        }
        mock_mount.assert_called_once_with(
            mount_point=str(mount_point.resolve()),
            cache_dir=str(tmp_path / "cache"),
            foreground=True,
            browser="brave",
        )

    @patch("ytmusicfs.cli.MountInspector.find_active_mount_point")
    @patch("ytmusicfs.cli.mount_filesystem")
    def test_mount_refuses_when_already_mounted(
        self, mock_mount, mock_active_mount, tmp_path
    ):
        mount_point = tmp_path / "music"
        active_mount = tmp_path / "active"
        mock_active_mount.return_value = active_mount
        args = make_mount_args(tmp_path, mount_point=str(mount_point), browser="brave")

        result = MountCommandHandler(args, logging.getLogger("test")).execute()

        config = ConfigManager(cache_dir=str(tmp_path / "cache"))
        assert result == 1
        mock_mount.assert_not_called()
        assert config.load_mount_state() == {
            "mount_point": str(active_mount),
            "browser": "brave",
            "pid": os.getpid(),
        }

    @patch("ytmusicfs.cli.MountInspector.find_active_mount_point", return_value=None)
    @patch("ytmusicfs.cli.mount_filesystem")
    def test_mount_reuses_saved_settings(self, mock_mount, mock_active_mount, tmp_path):
        mount_point = tmp_path / "music"
        config = ConfigManager(cache_dir=str(tmp_path / "cache"))
        config.save_user_config(
            {
                "last_mount_point": str(mount_point),
                "last_browser": "brave",
            }
        )
        args = make_mount_args(tmp_path)

        result = MountCommandHandler(args, logging.getLogger("test")).execute()

        assert result == 0
        mock_mount.assert_called_once_with(
            mount_point=str(mount_point.resolve()),
            cache_dir=str(tmp_path / "cache"),
            foreground=True,
            browser="brave",
        )

    @patch("ytmusicfs.cli.MountInspector.find_active_mount_point", return_value=None)
    def test_mount_saves_settings_before_mount_call(self, mock_active_mount, tmp_path):
        mount_point = tmp_path / "music"
        args = make_mount_args(tmp_path, mount_point=str(mount_point), browser="brave")
        config = ConfigManager(cache_dir=str(tmp_path / "cache"))

        def assert_config_saved(**kwargs):
            assert config.load_user_config()["last_mount_point"] == str(
                mount_point.resolve()
            )
            assert config.load_user_config()["last_browser"] == "brave"

        with patch("ytmusicfs.cli.mount_filesystem", side_effect=assert_config_saved):
            result = MountCommandHandler(args, logging.getLogger("test")).execute()

        assert result == 0

    def test_mount_without_settings_fails(self, tmp_path):
        logger = Mock()
        args = make_mount_args(tmp_path)

        result = MountCommandHandler(args, logger).execute()

        assert result == 1
        logger.error.assert_called_once()

    @patch("ytmusicfs.cli.MountInspector.find_active_mount_point", return_value=None)
    @patch("ytmusicfs.cli.mount_filesystem", side_effect=RuntimeError("auth failed"))
    def test_mount_failure_does_not_save_last_settings(
        self, mock_mount, mock_active_mount, tmp_path
    ):
        mount_point = tmp_path / "music"
        args = make_mount_args(tmp_path, mount_point=str(mount_point), browser="brave")

        result = MountCommandHandler(args, logging.getLogger("test")).execute()

        config = ConfigManager(cache_dir=str(tmp_path / "cache"))
        assert result == 1
        assert config.load_user_config() == {}
        assert config.load_mount_state() == {}

    @patch("ytmusicfs.cli.MountInspector.find_active_mount_point", return_value=None)
    @patch("ytmusicfs.cli.mount_filesystem", side_effect=RuntimeError("auth failed"))
    def test_mount_failure_restores_previous_settings(
        self, mock_mount, mock_active_mount, tmp_path
    ):
        previous_mount = tmp_path / "previous"
        failed_mount = tmp_path / "failed"
        config = ConfigManager(cache_dir=str(tmp_path / "cache"))
        config.save_user_config(
            {
                "last_mount_point": str(previous_mount),
                "last_browser": "brave",
            }
        )
        args = make_mount_args(
            tmp_path, mount_point=str(failed_mount), browser="firefox"
        )

        result = MountCommandHandler(args, logging.getLogger("test")).execute()

        assert result == 1
        assert config.load_user_config()["last_mount_point"] == str(previous_mount)
        assert config.load_user_config()["last_browser"] == "brave"
        assert config.load_mount_state() == {}


class TestUnmountCommandHandler:
    @patch("ytmusicfs.cli.subprocess.run")
    @patch("ytmusicfs.cli.shutil.which", return_value="/usr/bin/fusermount")
    @patch("ytmusicfs.cli.os.path.ismount", return_value=True)
    def test_unmount_uses_active_mount_state(
        self, mock_ismount, mock_which, mock_run, tmp_path
    ):
        mount_point = tmp_path / "music"
        mount_point.mkdir()
        config = ConfigManager(cache_dir=str(tmp_path / "cache"))
        config.save_mount_state({"mount_point": str(mount_point)})
        args = make_unmount_args(tmp_path)

        mock_ismount.side_effect = lambda path: path == mount_point
        with patch.object(MountInspector, "find_active_mount_point", return_value=None):
            result = UnmountCommandHandler(args, logging.getLogger("test")).execute()

        assert result == 0
        mock_ismount.assert_called_with(mount_point.resolve())
        mock_run.assert_called_once_with(
            ["/usr/bin/fusermount", "-u", str(mount_point.resolve())],
            check=True,
            capture_output=True,
            text=True,
        )
        assert config.load_mount_state() == {}

    @patch("ytmusicfs.cli.shutil.which", return_value="/usr/bin/fusermount")
    @patch("ytmusicfs.cli.os.path.ismount", return_value=False)
    def test_unmount_clears_stale_mount_state(self, mock_ismount, mock_which, tmp_path):
        mount_point = tmp_path / "music"
        mount_point.mkdir()
        config = ConfigManager(cache_dir=str(tmp_path / "cache"))
        config.save_mount_state({"mount_point": str(mount_point)})
        args = make_unmount_args(tmp_path)

        result = UnmountCommandHandler(args, logging.getLogger("test")).execute()

        assert result == 1
        assert config.load_mount_state() == {}

    @patch("ytmusicfs.cli.subprocess.run")
    @patch("ytmusicfs.cli.shutil.which", return_value="/usr/bin/fusermount")
    @patch("ytmusicfs.cli.os.path.ismount", side_effect=[False, True])
    @patch("ytmusicfs.cli.MountInspector.find_active_mount_point")
    def test_unmount_uses_detected_mount_when_state_is_stale(
        self, mock_active_mount, mock_ismount, mock_which, mock_run, tmp_path
    ):
        stale_mount = tmp_path / "stale"
        active_mount = tmp_path / "active"
        stale_mount.mkdir()
        active_mount.mkdir()
        mock_active_mount.return_value = active_mount
        config = ConfigManager(cache_dir=str(tmp_path / "cache"))
        config.save_mount_state({"mount_point": str(stale_mount)})
        args = make_unmount_args(tmp_path)

        result = UnmountCommandHandler(args, logging.getLogger("test")).execute()

        assert result == 0
        mock_run.assert_called_once_with(
            ["/usr/bin/fusermount", "-u", str(active_mount)],
            check=True,
            capture_output=True,
            text=True,
        )

    @patch("ytmusicfs.cli.subprocess.run")
    @patch("ytmusicfs.cli.shutil.which", return_value="/usr/bin/fusermount")
    @patch("ytmusicfs.cli.os.path.ismount", return_value=True)
    @patch("ytmusicfs.cli.MountInspector.find_active_mount_point")
    def test_unmount_uses_detected_mount_without_saved_state(
        self, mock_active_mount, mock_ismount, mock_which, mock_run, tmp_path
    ):
        active_mount = tmp_path / "active"
        active_mount.mkdir()
        mock_active_mount.return_value = active_mount
        args = make_unmount_args(tmp_path)

        result = UnmountCommandHandler(args, logging.getLogger("test")).execute()

        assert result == 0
        assert mock_run.call_args.args[0] == [
            "/usr/bin/fusermount",
            "-u",
            str(active_mount),
        ]

    @patch("ytmusicfs.cli.MountInspector.find_active_mount_point", return_value=None)
    def test_unmount_fails_when_no_mount_is_found(self, mock_active_mount, tmp_path):
        args = make_unmount_args(tmp_path)

        result = UnmountCommandHandler(args, logging.getLogger("test")).execute()

        assert result == 1

    @patch("ytmusicfs.cli.subprocess.run")
    @patch("ytmusicfs.cli.os.path.ismount", return_value=False)
    def test_unmount_explicit_path_that_is_not_mounted_fails(
        self, mock_ismount, mock_run, tmp_path
    ):
        mount_point = tmp_path / "music"
        mount_point.mkdir()
        config = ConfigManager(cache_dir=str(tmp_path / "cache"))
        config.save_mount_state({"mount_point": str(mount_point)})
        args = make_unmount_args(tmp_path, mount_point=str(mount_point))

        result = UnmountCommandHandler(args, logging.getLogger("test")).execute()

        assert result == 1
        mock_run.assert_not_called()
        assert config.load_mount_state() == {}

    @patch("ytmusicfs.cli.subprocess.run")
    @patch("ytmusicfs.cli.shutil.which", return_value=None)
    @patch("ytmusicfs.cli.os.path.ismount", return_value=True)
    def test_unmount_fails_without_fusermount_helper(
        self, mock_ismount, mock_which, mock_run, tmp_path
    ):
        mount_point = tmp_path / "music"
        mount_point.mkdir()
        args = make_unmount_args(tmp_path, mount_point=str(mount_point))

        result = UnmountCommandHandler(args, logging.getLogger("test")).execute()

        assert result == 1
        mock_run.assert_not_called()

    @patch("ytmusicfs.cli.shutil.which", side_effect=[None, "/usr/bin/fusermount3"])
    def test_find_unmount_command_falls_back_to_fusermount3(self, mock_which):
        assert UnmountCommandHandler.find_unmount_command() == "/usr/bin/fusermount3"
        assert mock_which.call_args_list == [call("fusermount"), call("fusermount3")]

    @pytest.mark.parametrize(
        ("stderr", "reason"), [(" not mounted \n", "not mounted"), ("", "exit code 3")]
    )
    def test_unmount_reports_fusermount_failure(self, tmp_path, caplog, stderr, reason):
        mount_point = tmp_path / "music"
        mount_point.mkdir()
        failure = subprocess.CalledProcessError(
            returncode=3,
            cmd=["fusermount", "-u", str(mount_point)],
            stderr=stderr,
        )
        args = make_unmount_args(tmp_path, mount_point=str(mount_point))

        with (
            patch("ytmusicfs.cli.subprocess.run", side_effect=failure),
            patch("ytmusicfs.cli.shutil.which", return_value="/usr/bin/fusermount"),
            patch("ytmusicfs.cli.os.path.ismount", return_value=True),
        ):
            result = UnmountCommandHandler(args, logging.getLogger("test")).execute()

        assert result == 1
        assert caplog.messages[-1] == f"Unmount failed: {reason}"


class TestMountInspector:
    @patch(
        "pathlib.Path.read_text",
        autospec=True,
        return_value=(
            "39 31 0:35 / /tmp/other rw,nosuid,nodev - fuse.other other rw\n"
            "40 31 0:36 / /home/astro/Music/ytmusic rw,nosuid,nodev "
            "- fuse.ytmusicfs unrelated-source rw\n"
        ),
    )
    def test_find_active_mount_point_parses_ytmusicfs_entry(self, mock_read_text):
        result = MountInspector.find_active_mount_point()

        assert result == Path("/home/astro/Music/ytmusic")
        mock_read_text.assert_called_once_with(
            Path("/proc/self/mountinfo"), encoding="utf-8"
        )

    @patch(
        "pathlib.Path.read_text",
        return_value=(
            "short line - x\n"
            "40 31 0:36 / /home/astro/My\\040Music rw,nosuid,nodev "
            "- fuse ytmusicfs rw\n"
        ),
    )
    def test_find_active_mount_point_skips_malformed_lines_and_decodes_spaces(
        self, mock_read_text
    ):
        assert MountInspector.find_active_mount_point() == Path("/home/astro/My Music")

    @patch(
        "pathlib.Path.read_text",
        return_value="39 31 0:35 / /tmp/other rw,nosuid,nodev - fuse.other other rw\n",
    )
    def test_find_active_mount_point_returns_none_without_match(self, mock_read_text):
        assert MountInspector.find_active_mount_point() is None

    @patch("pathlib.Path.read_text", side_effect=OSError("no procfs"))
    def test_find_active_mount_point_returns_none_when_mountinfo_unreadable(
        self, mock_read_text
    ):
        assert MountInspector.find_active_mount_point() is None


class TestStatusCommandHandler:
    @patch("ytmusicfs.cli.MountInspector.find_active_mount_point", return_value=None)
    def test_status_clears_stale_mount_state(self, mock_active_mount, tmp_path, capsys):
        config = ConfigManager(cache_dir=str(tmp_path / "cache"))
        config.save_mount_state({"mount_point": str(tmp_path / "music")})
        args = make_command_args(tmp_path)

        result = StatusCommandHandler(args, logging.getLogger("test")).execute()

        assert result == 0
        assert config.load_mount_state() == {}
        assert f"Active mount: none (cleared stale {tmp_path / 'music'})" in (
            capsys.readouterr().out
        )

    @patch("ytmusicfs.cli.MountInspector.find_active_mount_point")
    def test_status_prints_active_mount(self, mock_active_mount, tmp_path, capsys):
        mock_active_mount.return_value = tmp_path / "music"
        args = make_command_args(tmp_path)

        result = StatusCommandHandler(args, logging.getLogger("test")).execute()

        assert result == 0
        assert f"Active mount: {tmp_path / 'music'}" in capsys.readouterr().out

    @patch("ytmusicfs.cli.MountInspector.find_active_mount_point", return_value=None)
    def test_status_reports_no_mount_and_unset_settings(
        self, mock_active_mount, tmp_path, capsys
    ):
        args = make_command_args(tmp_path)

        result = StatusCommandHandler(args, logging.getLogger("test")).execute()

        out = capsys.readouterr().out
        assert result == 0
        assert "Active mount: none\n" in out
        assert "Saved browser: not set" in out
        assert "Saved mount point: not set" in out

    def test_status_identifies_the_config_and_saved_paths(self, tmp_path, capsys):
        args = make_command_args(tmp_path)
        config = ConfigManager(cache_dir=args.cache_dir)
        music = tmp_path / "my music"
        config.save_user_config(
            {"last_browser": "brave", "last_mount_point": str(music)}
        )

        with patch.object(MountInspector, "find_active_mount_point", return_value=None):
            assert (
                StatusCommandHandler(args, logging.getLogger("test.status")).execute()
                == 0
            )

        out = capsys.readouterr().out
        assert f"Version: {__version__}" in out
        assert f"Cache dir: {config.cache_dir}" in out
        assert f"Config file: {config.config_file}" in out
        assert f"Saved mount point: {music}" in out
        assert "Saved browser: brave" in out


class TestConfigCommandHandler:
    def test_set_saves_browser_and_resolved_mount_point(self, tmp_path, capsys):
        mount_point = tmp_path / "music"
        browser_args = make_command_args(
            tmp_path,
            config_action="set",
            key="browser",
            value="brave",
        )
        mount_args = make_command_args(
            tmp_path,
            config_action="set",
            key="mount-point",
            value=str(tmp_path / "old-folder" / ".." / "music"),
        )

        assert (
            ConfigCommandHandler(browser_args, logging.getLogger("test")).execute() == 0
        )
        assert (
            ConfigCommandHandler(mount_args, logging.getLogger("test")).execute() == 0
        )

        config = ConfigManager(cache_dir=str(tmp_path / "cache"))
        assert config.load_user_config()["last_browser"] == "brave"
        assert config.load_user_config()["last_mount_point"] == str(
            mount_point.resolve()
        )
        assert capsys.readouterr().out.splitlines() == [
            "Saved browser: brave",
            f"Saved mount-point: {mount_point.resolve()}",
        ]

    def test_show_prints_saved_values(self, tmp_path, capsys):
        config = ConfigManager(cache_dir=str(tmp_path / "cache"))
        config.save_user_config({"last_browser": "firefox"})
        args = make_command_args(tmp_path, config_action="show")

        result = ConfigCommandHandler(args, logging.getLogger("test")).execute()

        out = capsys.readouterr().out
        assert result == 0
        assert "mount-point: not set" in out
        assert "browser: firefox" in out
        assert f"config-file: {config.config_file}" in out

    def test_show_distinguishes_a_saved_mount_path_from_an_unset_browser(
        self, tmp_path, capsys
    ):
        args = make_command_args(tmp_path, config_action="show")
        config = ConfigManager(cache_dir=args.cache_dir)
        mount_point = tmp_path / "music"
        config.save_user_config({"last_mount_point": str(mount_point)})

        assert ConfigCommandHandler(args, logging.getLogger("test")).execute() == 0

        assert set(capsys.readouterr().out.splitlines()) >= {
            f"mount-point: {mount_point}",
            "browser: not set",
        }


class TestDoctorCommandHandler:
    @patch("ytmusicfs.cli.importlib.util.find_spec", return_value=object())
    @patch("ytmusicfs.cli.shutil.which", return_value="/usr/bin/tool")
    def test_doctor_succeeds_when_all_checks_pass(
        self, mock_which, mock_find_spec, tmp_path, capsys
    ):
        args = make_command_args(tmp_path)

        result = DoctorCommandHandler(args, logging.getLogger("test")).execute()

        out = capsys.readouterr().out
        assert result == 0
        assert "missing" not in out
        assert "fusermount: ok" in out

    def test_doctor_reports_unwritable_cache_after_other_checks_succeed(
        self, tmp_path, capsys
    ):
        args = make_command_args(tmp_path)
        with (
            patch(
                "ytmusicfs.cli.importlib.util.find_spec", return_value=object()
            ) as find,
            patch("ytmusicfs.cli.shutil.which", return_value="/usr/bin/tool"),
            patch("ytmusicfs.cli.os.access", return_value=False) as access,
        ):
            result = DoctorCommandHandler(
                args, logging.getLogger("test.doctor")
            ).execute()

        assert result == 1
        assert "cache dir writable: missing" in capsys.readouterr().out
        find.assert_called_once_with("fuse")
        access.assert_called_once_with(Path(args.cache_dir), os.W_OK)

    @patch("ytmusicfs.cli.importlib.util.find_spec", return_value=None)
    @patch("ytmusicfs.cli.shutil.which", return_value=None)
    def test_doctor_fails_when_a_check_is_missing(
        self, mock_which, mock_find_spec, tmp_path, capsys
    ):
        args = make_command_args(tmp_path)

        result = DoctorCommandHandler(args, logging.getLogger("test")).execute()

        out = capsys.readouterr().out
        assert result == 1
        assert "fusermount: missing" in out
        assert "python fuse module: missing" in out
        assert "cache dir writable: ok" in out

    def test_doctor_accepts_a_supported_runtime_without_node(self, tmp_path, capsys):
        binaries = {"fusermount": "/usr/bin/fusermount", "quickjs": "/opt/bin/quickjs"}
        with (
            patch("ytmusicfs.cli.importlib.util.find_spec", return_value=object()),
            patch("ytmusicfs.cli.shutil.which", side_effect=binaries.get) as which,
        ):
            args = make_command_args(tmp_path)
            assert DoctorCommandHandler(args, logging.getLogger("test")).execute() == 0

        assert "js runtime: ok" in capsys.readouterr().out
        which.assert_any_call("quickjs")


class TestCacheCommandHandler:
    @patch("ytmusicfs.cli.MountInspector.find_active_mount_point", return_value=None)
    def test_cache_clear_removes_an_audio_dir_without_a_ranges_dir(
        self, mock_active_mount, tmp_path, capsys
    ):
        cache_dir = tmp_path / "cache"
        audio_dir = cache_dir / "audio"
        audio_dir.mkdir(parents=True)
        (audio_dir / "song.m4a").write_bytes(b"cache")
        args = make_command_args(tmp_path, cache_action="clear")

        assert CacheCommandHandler(args, logging.getLogger("test")).execute() == 0

        assert not audio_dir.exists()
        assert "removed 1 file" in capsys.readouterr().out

    @patch("ytmusicfs.cli.MountInspector.find_active_mount_point", return_value=None)
    def test_cache_clear_removes_sqlite_files(
        self, mock_active_mount, tmp_path, capsys
    ):
        cache_dir = tmp_path / "cache"
        cache_dir.mkdir()
        _init_cache_db(cache_dir)
        (cache_dir / "cache.db-wal").write_bytes(b"empty fixture")
        (cache_dir / "cache.db-shm").write_bytes(b"empty fixture")
        audio_dir = cache_dir / "audio"
        audio_dir.mkdir()
        ranges_dir = cache_dir / "ranges"
        ranges_dir.mkdir()
        (audio_dir / "song.m4a").write_bytes(b"cache")
        args = make_command_args(tmp_path, cache_action="clear")

        result = CacheCommandHandler(args, logging.getLogger("test")).execute()

        assert result == 0
        assert not any(
            (cache_dir / name).exists() for name in CacheCommandHandler.CACHE_FILES
        )
        assert not audio_dir.exists()
        assert not ranges_dir.exists()
        assert not (cache_dir / ".clear_trigger").exists()
        assert not (cache_dir / ".refresh_trigger").exists()
        assert "removed 5 files" in capsys.readouterr().out

    def test_active_mount_trigger_preserves_error_and_releases_its_resources(
        self, tmp_path
    ):
        args = make_command_args(tmp_path, cache_action="refresh")
        logger = logging.getLogger("test.cache")
        with (
            patch(
                "ytmusicfs.cli.MountInspector.find_active_mount_point",
                return_value=tmp_path / "active",
            ),
            patch("ytmusicfs.thread_manager.ThreadManager") as make_thread_manager,
            patch("ytmusicfs.cache.CacheManager") as make_cache,
        ):
            manager = make_thread_manager.return_value
            cache = make_cache.return_value
            cache.record_cache_trigger.side_effect = OSError(
                "trigger directory unavailable"
            )

            with pytest.raises(OSError, match="trigger directory unavailable"):
                CacheCommandHandler(args, logger).execute()

        make_thread_manager.assert_called_once_with(logger=logger)
        make_cache.assert_called_once_with(
            thread_manager=manager,
            cache_dir=args.cache_dir,
            logger=logger,
        )
        cache.record_cache_trigger.assert_called_once_with("refresh")
        cache.close.assert_called_once_with()
        manager.shutdown.assert_called_once_with(wait=True, timeout=5.0)

    @patch("ytmusicfs.cli.MountInspector.find_active_mount_point", return_value=None)
    def test_cache_refresh_removes_sqlite_files_but_keeps_audio(
        self, mock_active_mount, tmp_path
    ):
        cache_dir = tmp_path / "cache"
        cache_dir.mkdir()
        _init_cache_db(cache_dir)
        audio_dir = cache_dir / "audio"
        audio_dir.mkdir()
        audio_file = audio_dir / "song.m4a"
        audio_file.write_bytes(b"cache")
        args = make_command_args(tmp_path, cache_action="refresh")

        result = CacheCommandHandler(args, logging.getLogger("test")).execute()

        assert result == 0
        assert not any(
            (cache_dir / name).exists() for name in CacheCommandHandler.CACHE_FILES
        )
        assert audio_file.exists()
        assert not (cache_dir / ".clear_trigger").exists()
        assert not (cache_dir / ".refresh_trigger").exists()

    @patch("ytmusicfs.cli.MountInspector.find_active_mount_point", return_value=None)
    def test_cache_refresh_removes_leftover_trigger_files(
        self, mock_active_mount, tmp_path, capsys
    ):
        cache_dir = tmp_path / "cache"
        cache_dir.mkdir()
        (cache_dir / ".clear_trigger").write_text("", encoding="utf-8")
        (cache_dir / ".refresh_trigger").write_text("", encoding="utf-8")
        args = make_command_args(tmp_path, cache_action="refresh")

        result = CacheCommandHandler(args, logging.getLogger("test")).execute()

        assert result == 0
        assert not (cache_dir / ".clear_trigger").exists()
        assert not (cache_dir / ".refresh_trigger").exists()
        assert "removed 2 files" in capsys.readouterr().out

    @patch("ytmusicfs.cli.MountInspector.find_active_mount_point")
    @pytest.mark.parametrize("cache_action", ["clear", "refresh"])
    def test_cache_mutation_works_while_mounted(
        self, mock_active_mount, tmp_path, capsys, cache_action
    ):
        mock_active_mount.return_value = tmp_path / "music"
        cache_dir = tmp_path / "cache"
        cache_dir.mkdir()
        db_path = cache_dir / "cache.db"
        with closing(sqlite3.connect(str(db_path))) as conn, conn:
            conn.execute(
                "CREATE TABLE repair_notifications (id INTEGER PRIMARY KEY, timestamp REAL, repair_data TEXT)"
            )
            conn.commit()
        args = make_command_args(tmp_path, cache_action=cache_action)

        result = CacheCommandHandler(args, logging.getLogger("test")).execute()

        assert result == 0
        assert (
            f"Cache {cache_action}: trigger sent to mount at {tmp_path / 'music'}"
            in capsys.readouterr().out
        )
        assert (cache_dir / f".{cache_action}_trigger").is_file()

    def test_read_database_stats_counts_existing_tables(self, tmp_path):
        cache_dir = tmp_path / "cache"
        cache_dir.mkdir()
        db_path = cache_dir / "cache.db"
        with closing(sqlite3.connect(str(db_path))) as conn, conn:
            conn.execute("CREATE TABLE cache_entries (key TEXT)")
            conn.execute("INSERT INTO cache_entries VALUES ('one')")

        stats = CacheCommandHandler.read_database_stats(db_path)

        assert stats == {"cache_entries": 1}

    def test_cache_stats_includes_hash_mappings_created_by_the_cache(
        self, tmp_path, capsys
    ):
        args = make_command_args(tmp_path, cache_action="stats")
        logger = logging.getLogger("test")
        manager = ThreadManager(logger=logger)
        cache = CacheManager(thread_manager=manager, cache_dir=args.cache_dir)
        try:
            cache.path_to_key("/a/" + "long path/" * 30)
            cache.conn.commit()
            assert CacheCommandHandler(args, logger).execute() == 0
        finally:
            cache.close()
            manager.shutdown(timeout=0)

        assert "hash_mappings: 1" in capsys.readouterr().out.splitlines()

    def test_audio_stats_counts_files_and_bytes(self, tmp_path):
        cache_dir = tmp_path / "cache"
        audio_dir = cache_dir / "audio"
        audio_dir.mkdir(parents=True)
        (audio_dir / "one.m4a").write_bytes(b"123")
        (audio_dir / "two.m4a").write_bytes(b"45")
        args = make_command_args(tmp_path, cache_action="stats")
        handler = CacheCommandHandler(args, logging.getLogger("test"))

        assert handler.audio_stats() == (2, 5)

    def test_audio_stats_returns_zero_without_audio_dir(self, tmp_path):
        args = make_command_args(tmp_path, cache_action="stats")
        handler = CacheCommandHandler(args, logging.getLogger("test"))

        assert handler.audio_stats() == (0, 0)

    def test_stats_reports_missing_database(self, tmp_path, capsys):
        args = make_command_args(tmp_path, cache_action="stats")

        result = CacheCommandHandler(args, logging.getLogger("test")).execute()

        assert result == 0
        assert "Cache database: missing" in capsys.readouterr().out

    def test_stats_prints_table_counts_and_audio_totals(self, tmp_path, capsys):
        cache_dir = tmp_path / "cache"
        cache_dir.mkdir()
        _init_cache_db(cache_dir)
        (cache_dir / "audio").mkdir()
        (cache_dir / "audio" / "one.m4a").write_bytes(b"1234")
        args = make_command_args(tmp_path, cache_action="stats")

        result = CacheCommandHandler(args, logging.getLogger("test")).execute()

        out = capsys.readouterr().out
        assert result == 0
        db_path = cache_dir / "cache.db"
        assert f"Cache database: {db_path}" in out
        assert f"Size: {db_path.stat().st_size} bytes" in out
        assert "cache_entries: 0" in out
        assert "hash_mappings: 0" in out
        assert "refresh_tracker: 0" in out
        assert "audio_files: 1" in out
        assert "audio_size: 4 bytes" in out


class TestRepairCommandHandler:
    @pytest.fixture
    def repair_env(self, tmp_path):
        config = ConfigManager(cache_dir=str(tmp_path / "cache"))
        config.save_user_config({"last_browser": "brave"})
        repairer = Mock()
        thread_manager = Mock()
        cache = Mock()
        with (
            patch(
                "ytmusicfs.thread_manager.ThreadManager", return_value=thread_manager
            ) as make_thread_manager,
            patch("ytmusicfs.cache.CacheManager", return_value=cache) as make_cache,
            patch("ytmusicfs.yt_dlp_utils.YTDLPUtils") as make_yt_dlp,
            patch("ytmusicfs.auth_adapter.YTMusicAuthAdapter") as mock_auth,
            patch("ytmusicfs.client.YouTubeMusicClient") as make_client,
            patch("ytmusicfs.processor.TrackProcessor") as make_processor,
            patch(
                "ytmusicfs.repair.LikedSongsRepairer", return_value=repairer
            ) as make_repairer,
        ):
            yield {
                "args": make_command_args(tmp_path),
                "repairer": repairer,
                "cache": cache,
                "thread_manager": thread_manager,
                "auth": mock_auth,
                "make_thread_manager": make_thread_manager,
                "make_cache": make_cache,
                "make_yt_dlp": make_yt_dlp,
                "make_client": make_client,
                "make_processor": make_processor,
                "make_repairer": make_repairer,
            }

    @staticmethod
    def _stats(**overrides):
        stats = {"checked": 2, "repaired": 0, "skipped": 0, "failed": 0, "removed": 0}
        stats.update(overrides)
        return stats

    @staticmethod
    def _repair():
        return LikedSongRepair(
            path="/liked_songs/Old.m4a",
            old_video_id="old-id",
            new_video_id="new-id",
            old_track={"title": "Old Song"},
            replacement={"title": "New Song"},
        )

    def test_repair_liked_songs_requires_saved_browser(self, tmp_path):
        args = make_command_args(tmp_path)

        result = RepairCommandHandler(args, logging.getLogger("test")).execute()

        assert result == 1

    def test_repair_with_nothing_to_fix_reports_summary(self, repair_env, capsys):
        stats = self._stats()
        del stats["removed"]
        repair_env["repairer"].plan_repairs.return_value = ([], [], stats)
        arguments = repair_env["args"]
        logger = logging.getLogger("test.repair")

        result = RepairCommandHandler(arguments, logger).execute()

        assert result == 0
        assert "checked 2, repaired 0, removed 0" in capsys.readouterr().out
        repair_env["repairer"].apply_repairs.assert_not_called()
        repair_env["cache"].close.assert_called_once()
        repair_env["thread_manager"].shutdown.assert_called_once_with(
            wait=True, timeout=10.0
        )
        repair_env["make_thread_manager"].assert_called_once_with(logger=logger)
        repair_env["make_cache"].assert_called_once_with(
            thread_manager=repair_env["thread_manager"],
            cache_dir=arguments.cache_dir,
            logger=logger,
        )
        repair_env["make_yt_dlp"].assert_called_once_with(
            thread_manager=repair_env["thread_manager"], logger=logger
        )
        yt_dlp_utils = repair_env["make_yt_dlp"].return_value
        repair_env["auth"].assert_called_once_with(
            browser="brave", yt_dlp_utils=yt_dlp_utils, logger=logger
        )
        repair_env["make_client"].assert_called_once_with(
            repair_env["auth"].return_value, logger=logger
        )
        repair_env["make_processor"].assert_called_once_with(
            cache_manager=repair_env["cache"], logger=logger
        )
        repair_env["make_repairer"].assert_called_once_with(
            RepairDependencies(
                client=repair_env["make_client"].return_value,
                cache=repair_env["cache"],
                processor=repair_env["make_processor"].return_value,
                yt_dlp=yt_dlp_utils,
                browser="brave",
                sync_account=True,
                logger=logger,
            )
        )

    @pytest.mark.parametrize("answer", ["y", "  YES  "])
    def test_repair_applies_changes_when_confirmed(
        self, repair_env, monkeypatch, capsys, answer
    ):
        repairer = repair_env["repairer"]
        repairs = [self._repair()]
        removals = [("dead-id", "/liked_songs/Dead.m4a")]
        repairer.plan_repairs.return_value = (
            repairs,
            removals,
            self._stats(),
        )
        repairer.apply_repairs.return_value = 1
        repairer.apply_removals.return_value = 1
        prompts = []

        def confirm(prompt):
            prompts.append(prompt)
            return answer

        monkeypatch.setattr("builtins.input", confirm)

        result = RepairCommandHandler(
            repair_env["args"], logging.getLogger("test")
        ).execute()

        out = capsys.readouterr().out
        assert result == 0
        assert len(prompts) == 1 and prompts[0].endswith("[y/N] ")
        assert "Planned liked-song account changes:" in out
        assert "Planned removals (no replacement found):" in out
        assert "- Old Song" in out
        assert "like:   new-id (New Song)" in out
        assert "unlike: old-id" in out
        assert "- /liked_songs/Dead.m4a" in out
        assert "unlike: dead-id" in out
        assert "repaired 1, removed 1" in out
        repairer.apply_repairs.assert_called_once_with(repairs)
        repairer.apply_removals.assert_called_once_with(removals)

    def test_repair_cancelled_skips_account_changes(
        self, repair_env, monkeypatch, capsys
    ):
        repairer = repair_env["repairer"]
        repairer.plan_repairs.return_value = (
            [self._repair()],
            [],
            self._stats(skipped=2),
        )
        monkeypatch.setattr("builtins.input", lambda prompt: "n")

        result = RepairCommandHandler(
            repair_env["args"], logging.getLogger("test")
        ).execute()

        out = capsys.readouterr().out
        assert result == 0
        assert "Repair cancelled" in out
        assert "skipped 3" in out
        repairer.apply_repairs.assert_not_called()

    def test_repair_returns_failure_when_checks_failed(self, repair_env, monkeypatch):
        repairer = repair_env["repairer"]
        repairer.plan_repairs.return_value = (
            [],
            [("dead-id", "/liked_songs/Dead.m4a")],
            self._stats(failed=1),
        )
        monkeypatch.setattr("builtins.input", lambda prompt: "")

        result = RepairCommandHandler(
            repair_env["args"], logging.getLogger("test")
        ).execute()

        assert result == 1

    def test_repair_releases_resources_when_planning_raises(self, repair_env):
        repair_env["repairer"].plan_repairs.side_effect = RuntimeError("boom")

        with pytest.raises(RuntimeError, match="boom"):
            RepairCommandHandler(
                repair_env["args"], logging.getLogger("test")
            ).execute()

        repair_env["cache"].close.assert_called_once()
        repair_env["thread_manager"].shutdown.assert_called_once()


class TestLogsCommandHandler:
    def test_logs_shows_last_50_lines_by_default(self, tmp_path, monkeypatch, capsys):
        log_file = tmp_path / "ytmusicfs.log"
        lines = [f"line {i}" for i in range(60)]
        log_file.write_text("\n".join(lines), encoding="utf-8")
        monkeypatch.setattr("ytmusicfs.cli.LOG_FILE", log_file)
        args = argparse.Namespace(tail=50, path=False)

        result = LogsCommandHandler(args, logging.getLogger("test")).execute()

        captured = capsys.readouterr()
        assert result == 0
        assert "line 10" in captured.out
        assert "line 59" in captured.out
        assert "line 0" not in captured.out

    def test_logs_shows_custom_tail_count(self, tmp_path, monkeypatch, capsys):
        log_file = tmp_path / "ytmusicfs.log"
        lines = [f"line {i}" for i in range(20)]
        log_file.write_text("\n".join(lines), encoding="utf-8")
        monkeypatch.setattr("ytmusicfs.cli.LOG_FILE", log_file)
        args = argparse.Namespace(tail=5, path=False)

        result = LogsCommandHandler(args, logging.getLogger("test")).execute()

        captured = capsys.readouterr()
        assert result == 0
        assert captured.out.strip().splitlines() == [
            "line 15",
            "line 16",
            "line 17",
            "line 18",
            "line 19",
        ]

    def test_logs_path_shows_file_path(self, tmp_path, monkeypatch, capsys):
        log_file = tmp_path / "ytmusicfs.log"
        log_file.write_text("some log content", encoding="utf-8")
        monkeypatch.setattr("ytmusicfs.cli.LOG_FILE", log_file)
        args = argparse.Namespace(tail=50, path=True)

        result = LogsCommandHandler(args, logging.getLogger("test")).execute()

        captured = capsys.readouterr()
        assert result == 0
        assert str(log_file) in captured.out

    def test_logs_missing_file_returns_error(self, tmp_path, monkeypatch, capsys):
        log_file = tmp_path / "nonexistent.log"
        monkeypatch.setattr("ytmusicfs.cli.LOG_FILE", log_file)
        args = argparse.Namespace(tail=50, path=False)

        result = LogsCommandHandler(args, logging.getLogger("test")).execute()

        captured = capsys.readouterr()
        assert result == 1
        assert "No log file found" in captured.err


class TestServiceCommandHandler:
    @pytest.fixture
    def service_file(self, tmp_path, monkeypatch):
        service_file = tmp_path / "systemd" / "user" / "ytmusicfs.service"
        monkeypatch.setattr("ytmusicfs.cli.SYSTEMD_USER_DIR", service_file.parent)
        monkeypatch.setattr("ytmusicfs.cli.SYSTEMD_SERVICE_FILE", service_file)
        return service_file

    @staticmethod
    def _save_mount_settings(tmp_path):
        ConfigManager(cache_dir=str(tmp_path / "cache")).save_user_config(
            {
                "last_mount_point": str(tmp_path / "music"),
                "last_browser": "brave",
            }
        )

    @pytest.mark.usefixtures("ascii_default_text_files")
    @pytest.mark.parametrize("on_path", [True, False])
    def test_service_install_writes_user_unit(
        self, tmp_path, service_file, monkeypatch, capsys, on_path
    ):
        self._save_mount_settings(tmp_path)
        args = argparse.Namespace(service_action="install", debug=False)
        executable = "/usr/bin/ytmusicfs" if on_path else "/custom/música/ytmusicfs"
        monkeypatch.setattr(sys, "argv", [executable, "service", "install"])
        if not on_path:
            service_file.parent.mkdir(parents=True)

        with (
            patch("ytmusicfs.cli.subprocess.run") as mock_run,
            patch(
                "ytmusicfs.cli.shutil.which",
                return_value=executable if on_path else None,
            ) as mock_which,
        ):
            result = ServiceCommandHandler(args, logging.getLogger("test")).execute()

        assert result == 0
        mock_which.assert_called_once_with("ytmusicfs")
        unit = configparser.ConfigParser(interpolation=None)
        unit.optionxform = str
        unit.read_string(service_file.read_text(encoding="utf-8"))
        assert unit["Unit"]["Description"]
        assert dict(unit["Service"]) == {
            "Type": "simple",
            "ExecStart": f"{executable} mount --foreground",
            "ExecStop": f"{executable} unmount",
            "Restart": "on-failure",
        }
        assert unit["Install"]["WantedBy"] == "default.target"
        assert str(service_file) in capsys.readouterr().out
        assert mock_run.call_count == 2
        mock_run.assert_any_call(
            ["systemctl", "--user", "daemon-reload"],
            check=True,
            capture_output=True,
            text=True,
        )
        mock_run.assert_any_call(
            ["systemctl", "--user", "enable", "ytmusicfs.service"],
            check=True,
            capture_output=True,
            text=True,
        )

    @pytest.mark.parametrize(
        "settings", [{}, {"last_browser": "brave"}, {"last_mount_point": "/music"}]
    )
    def test_service_install_requires_saved_settings(
        self, service_file, settings, capsys
    ):
        args = argparse.Namespace(service_action="install", debug=False)
        ConfigManager().save_user_config(settings)

        result = ServiceCommandHandler(args, logging.getLogger("test")).execute()

        assert result == 1
        assert not service_file.exists()
        assert (
            "ytmusicfs mount --mount-point ~/Music/ytmusic --browser brave"
            in capsys.readouterr().err
        )

    def test_service_reports_corrupt_configuration_to_its_logger(self, caplog):
        logger = logging.getLogger("service-fixture")
        ConfigManager().config_file.write_text("{not JSON}")
        args = argparse.Namespace(service_action="install", debug=False)

        handler = ServiceCommandHandler(args, logger)

        assert handler.logger is logger
        assert handler.execute() == 1

        assert caplog.records[-1].name == logger.name

    @patch(
        "ytmusicfs.cli.subprocess.run",
        side_effect=subprocess.CalledProcessError(1, ["systemctl"], stderr="denied"),
    )
    @patch("ytmusicfs.cli.shutil.which", return_value="/usr/bin/ytmusicfs")
    def test_service_install_stops_when_daemon_reload_fails(
        self, mock_which, mock_run, tmp_path, service_file, capsys
    ):
        self._save_mount_settings(tmp_path)
        args = argparse.Namespace(service_action="install", debug=False)

        result = ServiceCommandHandler(args, logging.getLogger("test")).execute()

        assert result == 1
        assert mock_run.call_count == 1
        assert "systemctl daemon-reload failed: denied" in capsys.readouterr().err

    @patch("ytmusicfs.cli.subprocess.run")
    def test_service_action_runs_systemctl_for_unit(self, mock_run, capsys):
        args = argparse.Namespace(service_action="restart", debug=False)

        result = ServiceCommandHandler(args, logging.getLogger("test")).execute()

        assert result == 0
        assert mock_run.call_args.args[0] == [
            "systemctl",
            "--user",
            "restart",
            "ytmusicfs.service",
        ]
        assert "systemctl restart: ok" in capsys.readouterr().out

    @patch("ytmusicfs.cli.subprocess.run", side_effect=FileNotFoundError)
    def test_service_action_reports_missing_systemctl(self, mock_run, capsys):
        args = argparse.Namespace(service_action="start", debug=False)

        result = ServiceCommandHandler(args, logging.getLogger("test")).execute()

        assert result == 1
        assert "Missing systemctl" in capsys.readouterr().err

    @patch(
        "ytmusicfs.cli.subprocess.run",
        side_effect=subprocess.CalledProcessError(3, ["systemctl"], stderr=""),
    )
    def test_service_action_reports_exit_code_without_stderr(self, mock_run, capsys):
        args = argparse.Namespace(service_action="status", debug=False)

        result = ServiceCommandHandler(args, logging.getLogger("test")).execute()

        assert result == 1
        assert "systemctl status failed: exit code 3" in capsys.readouterr().err


class TestMain:
    @pytest.mark.parametrize(
        ("command", "handler_name", "expected"),
        [
            (
                ["unmount", "--mount-point", "/music"],
                "UnmountCommandHandler",
                {"mount_point": "/music"},
            ),
            (
                ["unmount", "-m", "/music"],
                "UnmountCommandHandler",
                {"mount_point": "/music"},
            ),
            (["status"], "StatusCommandHandler", {}),
            (["config", "show"], "ConfigCommandHandler", {"config_action": "show"}),
            (
                ["config", "set", "browser", "brave"],
                "ConfigCommandHandler",
                {"config_action": "set", "key": "browser", "value": "brave"},
            ),
            (["doctor"], "DoctorCommandHandler", {}),
            (["repair"], "RepairCommandHandler", {}),
            (["cache", "stats"], "CacheCommandHandler", {"cache_action": "stats"}),
            (["cache", "clear"], "CacheCommandHandler", {"cache_action": "clear"}),
            (["cache", "refresh"], "CacheCommandHandler", {"cache_action": "refresh"}),
            (["logs"], "LogsCommandHandler", {"tail": 50, "skip_log_file": True}),
            *[
                (
                    ["service", action],
                    "ServiceCommandHandler",
                    {"service_action": action},
                )
                for action in ("install", "start", "stop", "restart", "status")
            ],
        ],
    )
    def test_command_dispatch_passes_parsed_args_and_logger(
        self, monkeypatch, command, handler_name, expected
    ):
        handler = Mock()
        handler.return_value.execute.return_value = 7
        if handler_name == "ConfigCommandHandler":
            handler.VALID_KEYS = ConfigCommandHandler.VALID_KEYS
        setup = Mock()
        monkeypatch.setattr(cli, handler_name, handler)
        monkeypatch.setattr(cli, "setup_logging", setup)
        monkeypatch.setattr(sys, "argv", ["ytmusicfs", *command])

        assert main() == 7

        args, logger = handler.call_args.args
        assert args.command == command[0]
        assert {key: getattr(args, key) for key in expected} == expected
        assert logger is setup.return_value
        setup.assert_called_once_with(args)
        handler.return_value.execute.assert_called_once_with()

    @pytest.mark.parametrize(
        "command", ["mount", "unmount", "status", "config", "doctor", "repair", "cache"]
    )
    @pytest.mark.parametrize(
        ("cache_flag", "debug_flag"), [("-c", "-d"), ("--cache-dir", "--debug")]
    )
    def test_shared_parser_flags_reach_the_command(
        self, command, cache_flag, debug_flag
    ):
        nested = {"config": ["show"], "cache": ["stats"]}.get(command, [])
        parser = cli.build_parser()
        default = parser.parse_args([command, *nested])
        assert default.cache_dir is None
        assert default.debug is False

        parsed = parser.parse_args(
            [command, cache_flag, "/cache path", debug_flag, *nested]
        )
        assert parsed.cache_dir == "/cache path"
        assert parsed.debug is True

    @pytest.mark.parametrize(
        "command",
        [
            ["config", "show"],
            ["config", "set", "browser", "brave"],
            ["cache", "stats"],
            ["cache", "refresh"],
            ["cache", "clear"],
        ],
    )
    def test_nested_parser_can_override_parent_flags(self, command):
        parent, subcommand, *positionals = command
        parsed = cli.build_parser().parse_args(
            [
                parent,
                "-c",
                "/parent-cache",
                subcommand,
                "-c",
                "/child-cache",
                "-d",
                *positionals,
            ]
        )

        assert parsed.cache_dir == "/child-cache"
        assert parsed.debug is True

    @pytest.mark.parametrize("command", ["--debug", "-d"])
    def test_service_inherits_parent_debug_option(self, command):
        parsed = cli.build_parser().parse_args(["service", command, "start"])
        assert parsed.debug is True

    def test_mount_accepts_long_option_names(self):
        parsed = cli.build_parser().parse_args(
            [
                "mount",
                "--mount-point",
                "/my music",
                "--browser",
                "brave",
                "-f",
            ]
        )
        assert parsed.mount_point == "/my music"
        assert parsed.browser == "brave"
        assert parsed.foreground is True

    @pytest.mark.parametrize("command", [[], ["config"], ["cache"], ["service"]])
    def test_parser_requires_command_at_each_level(self, command, capsys):
        with pytest.raises(SystemExit) as error:
            cli.build_parser().parse_args(command)

        assert error.value.code == 2
        assert "required" in capsys.readouterr().err

    def test_config_set_rejects_an_unknown_setting_before_dispatch(self, capsys):
        with pytest.raises(SystemExit) as error:
            cli.build_parser().parse_args(["config", "set", "unknown", "value"])

        assert error.value.code == 2
        assert "invalid choice" in capsys.readouterr().err

    @pytest.mark.parametrize("option", ["--version", "-v"])
    def test_version_option_reports_package_version(self, monkeypatch, capsys, option):
        monkeypatch.setattr(sys, "argv", ["ytmusicfs", option])

        with pytest.raises(SystemExit) as error:
            main()

        assert error.value.code == 0
        assert capsys.readouterr().out.strip() == f"YTMusicFS {__version__}"

    def test_logs_replaces_damaged_utf8_without_losing_recent_lines(
        self, tmp_path, monkeypatch, capsys, ascii_default_text_files
    ):
        log_file = tmp_path / "damaged.log"
        log_file.write_bytes(b"old\ntrend \xc3\xa9\npartial\xff\n")
        monkeypatch.setattr(cli, "LOG_FILE", log_file)
        monkeypatch.setattr(sys, "argv", ["ytmusicfs", "logs", "--tail", "2"])

        assert main() == 0
        assert capsys.readouterr().out.splitlines() == ["trend é", "partial�"]

    def test_logs_without_options_prints_the_last_fifty_lines(
        self, tmp_path, monkeypatch, capsys
    ):
        log_file = tmp_path / "existing.log"
        entries = [f"entry {index}" for index in range(60)]
        log_file.write_text("\n".join(entries) + "\n")
        monkeypatch.setattr(cli, "LOG_FILE", log_file)
        monkeypatch.setattr(sys, "argv", ["ytmusicfs", "logs"])

        assert main() == 0
        assert capsys.readouterr().out.splitlines() == entries[-50:]

    def test_logs_path_and_debug_flags_work_together(
        self, tmp_path, monkeypatch, capsys
    ):
        log_file = tmp_path / "existing.log"
        log_file.write_text("contents\n")
        monkeypatch.setattr(cli, "LOG_FILE", log_file)
        monkeypatch.setattr(sys, "argv", ["ytmusicfs", "logs", "--path", "-d"])

        assert main() == 0

        assert capsys.readouterr().out.strip() == str(log_file)
        assert logging.getLogger().level == logging.DEBUG

    def test_cache_options_work_after_subcommand(self, monkeypatch, tmp_path):
        captured = {}

        def fake_execute(self):
            captured["cache_action"] = self.args.cache_action
            captured["cache_dir"] = self.args.cache_dir
            captured["debug"] = self.args.debug
            return 0

        monkeypatch.setattr(
            sys,
            "argv",
            [
                "ytmusicfs",
                "cache",
                "refresh",
                "--cache-dir",
                str(tmp_path / "custom-cache"),
                "--debug",
            ],
        )
        monkeypatch.setattr(CacheCommandHandler, "execute", fake_execute)

        assert main() == 0
        assert captured == {
            "cache_action": "refresh",
            "cache_dir": str(tmp_path / "custom-cache"),
            "debug": True,
        }

    @pytest.mark.parametrize("option", ["-d", "--debug"])
    def test_service_debug_works_after_subcommand(self, monkeypatch, option):
        captured = {}

        def fake_execute(self):
            captured["service_action"] = self.args.service_action
            captured["debug"] = self.args.debug
            return 0

        monkeypatch.setattr(sys, "argv", ["ytmusicfs", "service", "status", option])
        monkeypatch.setattr(ServiceCommandHandler, "execute", fake_execute)

        assert main() == 0
        assert captured == {"service_action": "status", "debug": True}

    def test_mount_command_passes_parsed_options_to_handler(
        self, monkeypatch, tmp_path, restore_root_logging
    ):
        captured = {}

        def fake_execute(self):
            captured["args"] = self.args
            return 0

        monkeypatch.setattr(
            sys,
            "argv",
            [
                "ytmusicfs",
                "mount",
                "-m",
                str(tmp_path / "music"),
                "-b",
                "brave",
                "--foreground",
                "-c",
                str(tmp_path / "cache"),
            ],
        )
        monkeypatch.setattr(MountCommandHandler, "execute", fake_execute)

        assert main() == 0
        args = captured["args"]
        assert args.mount_point == str(tmp_path / "music")
        assert args.browser == "brave"
        assert args.foreground is True
        assert args.cache_dir == str(tmp_path / "cache")

    def test_mount_command_returns_failure_when_mount_raises(
        self, monkeypatch, tmp_path, restore_root_logging
    ):
        monkeypatch.setattr(
            sys,
            "argv",
            [
                "ytmusicfs",
                "mount",
                "-m",
                str(tmp_path / "music"),
                "-b",
                "brave",
                "-f",
                "-c",
                str(tmp_path / "cache"),
            ],
        )
        with (
            patch(
                "ytmusicfs.cli.MountInspector.find_active_mount_point",
                return_value=None,
            ),
            patch(
                "ytmusicfs.cli.mount_filesystem",
                side_effect=RuntimeError("fuse unavailable"),
            ) as mock_mount,
        ):
            assert main() == 1

        mock_mount.assert_called_once()

    def test_logs_command_does_not_create_missing_log_file(
        self, tmp_path, monkeypatch, capsys
    ):
        log_file = tmp_path / "missing.log"
        monkeypatch.setattr("ytmusicfs.cli.LOG_FILE", log_file)
        monkeypatch.setattr(sys, "argv", ["ytmusicfs", "logs"])

        assert main() == 1

        captured = capsys.readouterr()
        assert "No log file found" in captured.err
        assert not log_file.exists()

    def test_logs_rejects_non_positive_tail(self, monkeypatch, capsys):
        monkeypatch.setattr(sys, "argv", ["ytmusicfs", "logs", "--tail", "0"])

        with pytest.raises(SystemExit) as exc_info:
            main()

        assert exc_info.value.code == 2
        assert "must be greater than 0" in capsys.readouterr().err

    def test_running_module_exits_with_command_status(
        self, tmp_path, monkeypatch, capsys
    ):
        monkeypatch.setenv("HOME", str(tmp_path))
        monkeypatch.setattr(sys, "argv", ["ytmusicfs", "logs"])

        with warnings.catch_warnings(), pytest.raises(SystemExit) as exc_info:
            # runpy warns that ytmusicfs.cli is already imported.
            warnings.simplefilter("ignore", RuntimeWarning)
            runpy.run_module("ytmusicfs.cli", run_name="__main__")

        assert exc_info.value.code == 1
        assert "No log file found" in capsys.readouterr().err
        assert not (tmp_path / ".cache" / "ytmusicfs" / "logs").exists()

    def test_main_requires_a_command(self, monkeypatch, capsys):
        monkeypatch.setattr(sys, "argv", ["ytmusicfs"])

        with pytest.raises(SystemExit) as exc_info:
            main()

        assert exc_info.value.code == 2

    def test_main_errors_when_parsed_command_has_no_handler(self, monkeypatch):
        monkeypatch.setattr(sys, "argv", ["ytmusicfs"])
        monkeypatch.setattr(cli, "build_parser", argparse.ArgumentParser)

        with pytest.raises(SystemExit) as exc_info:
            main()

        assert exc_info.value.code == 2

    def test_main_treats_non_int_handler_result_as_failure(self, monkeypatch):
        parser = argparse.ArgumentParser()
        parser.set_defaults(func=lambda args: None)
        monkeypatch.setattr(sys, "argv", ["ytmusicfs"])
        monkeypatch.setattr(cli, "build_parser", lambda: parser)

        assert main() == 1
