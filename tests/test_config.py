#!/usr/bin/env python3

import codecs
import json
from pathlib import Path
from unittest.mock import Mock, patch

import pytest

from ytmusicfs.config import ConfigManager


@pytest.fixture
def config(tmp_path):
    return ConfigManager(
        cache_dir=str(tmp_path / "cache"),
        config_dir=str(tmp_path / "config"),
        logger=Mock(),
    )


class TestConfigManager:
    def test_init_creates_explicit_directories(self, config, tmp_path):
        assert config.cache_dir == tmp_path / "cache"
        assert config.config_dir == tmp_path / "config"
        assert config.cache_dir.is_dir()
        assert config.config_dir.is_dir()
        assert config.config_file == tmp_path / "config" / "config.json"
        assert config.mount_state_file == tmp_path / "cache" / "mount.json"
        assert config.cache_timeout == ConfigManager.DEFAULT_CACHE_TIMEOUT

    def test_init_uses_default_directories_when_not_given(self, tmp_path, monkeypatch):
        cache_dir = tmp_path / "defaults" / "cache" / "music"
        config_dir = tmp_path / "defaults" / "config" / "music"
        monkeypatch.setattr(ConfigManager, "DEFAULT_CACHE_DIR", cache_dir)
        monkeypatch.setattr(ConfigManager, "DEFAULT_CONFIG_DIR", config_dir)

        config = ConfigManager()

        assert config.cache_dir == cache_dir
        assert config.config_dir == config_dir
        assert config.cache_dir.is_dir()
        assert config.config_dir.is_dir()
        assert config.logger.name == "ytmusicfs.config"

    def test_load_user_config_returns_empty_dict_when_missing(self, config):
        assert config.load_user_config() == {}

    def test_save_user_config_round_trips_as_sorted_json(self, config):
        with patch.object(
            Path, "write_text", autospec=True, side_effect=Path.write_text
        ) as write:
            config.save_user_config({"last_browser": "brave", "a": 1})

        assert config.load_user_config() == {"last_browser": "brave", "a": 1}
        assert codecs.lookup(write.call_args.kwargs["encoding"]).name == "utf-8"
        text = config.config_file.read_text(encoding="utf-8")
        assert text.endswith("\n")
        assert text.index('"a"') < text.index('"last_browser"')
        assert text.splitlines()[1:-1] == ['  "a": 1,', '  "last_browser": "brave"']

    def test_save_mount_state_recreates_missing_parent_directory(self, tmp_path):
        config = ConfigManager(
            cache_dir=str(tmp_path / "parent" / "cache"),
            config_dir=str(tmp_path / "config"),
        )
        config.cache_dir.rmdir()
        config.cache_dir.parent.rmdir()

        config.save_mount_state({"mount_point": "/mnt/music"})

        assert config.load_mount_state() == {"mount_point": "/mnt/music"}

    def test_clear_mount_state_removes_file_and_tolerates_missing(self, config):
        config.save_mount_state({"mount_point": "/mnt/music"})

        config.clear_mount_state()
        config.clear_mount_state()

        assert not config.mount_state_file.exists()
        assert config.load_mount_state() == {}

    def test_load_ignores_invalid_json(self, config):
        config.config_file.write_text("{not json", encoding="utf-8")

        assert config.load_user_config() == {}
        config.logger.warning.assert_called_once()

    def test_load_ignores_unreadable_file(self, config):
        config.config_file.mkdir()

        assert config.load_user_config() == {}
        config.logger.warning.assert_called_once()

    def test_load_ignores_non_object_json(self, config):
        config.mount_state_file.write_text(json.dumps([1, 2]), encoding="utf-8")

        assert config.load_mount_state() == {}
        config.logger.warning.assert_called_once()

    def test_load_reads_unescaped_utf8_paths(self, config, ascii_default_text_files):
        config.mount_state_file.write_bytes('{"mount_point": "/música"}'.encode())

        assert config.load_mount_state() == {"mount_point": "/música"}

    def test_load_ignores_config_with_invalid_utf8(self, config):
        config.config_file.write_bytes(b'{"last_mount_point": "/\xff"}')

        assert config.load_user_config() == {}
        config.logger.warning.assert_called_once()
