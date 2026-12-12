#!/usr/bin/env python3

import errno
import json
import logging
import math
import os
import shutil
import stat
import tempfile
import threading
import time
import unittest
from concurrent.futures import Future
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, call, patch

from fuse import FuseOSError

from ytmusicfs import __version__
from ytmusicfs.dependencies import (
    ContentFetcherDependencies,
    FileHandlerDependencies,
    RepairDependencies,
)
from ytmusicfs.filesystem import HotPath, YouTubeMusicFS, mount_ytmusicfs


class YouTubeMusicFSTestCase(unittest.TestCase):
    """Base fixture: a YouTubeMusicFS whose collaborators are all mocks."""

    def setUp(self):
        self.temp_dir = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.temp_dir, ignore_errors=True)
        with (
            patch("ytmusicfs.filesystem.ThreadManager") as mock_thread_manager,
            patch("ytmusicfs.filesystem.YTDLPUtils") as mock_yt_dlp_utils,
            patch("ytmusicfs.filesystem.YTMusicAuthAdapter") as mock_auth,
            patch("ytmusicfs.filesystem.YouTubeMusicClient") as mock_client,
            patch("ytmusicfs.filesystem.TrackProcessor") as mock_processor,
            patch("ytmusicfs.filesystem.CacheManager") as mock_cache,
            patch("ytmusicfs.filesystem.ContentFetcher") as mock_fetcher,
            patch("ytmusicfs.filesystem.PathRouter") as mock_router,
            patch("ytmusicfs.filesystem.FileHandler") as mock_file_handler,
            patch("ytmusicfs.filesystem.MetadataManager") as mock_metadata,
        ):
            self.mock_thread_manager = mock_thread_manager.return_value
            self.mock_thread_manager.create_lock.side_effect = threading.RLock
            self.mock_thread_manager.is_shutdown.return_value = False
            self.mock_yt_dlp_utils = mock_yt_dlp_utils.return_value
            self.mock_client = mock_client.return_value
            self.mock_cache = mock_cache.return_value
            self.mock_cache.cache_dir = self.temp_dir
            self.mock_cache.get.return_value = None
            self.mock_cache.get_many.return_value = {}
            self.mock_cache.get_entry_type.return_value = None
            self.mock_cache.get_duration.return_value = None
            self.mock_cache.get_file_attrs_from_parent_dir.return_value = None
            self.mock_cache.get_directory_listing_with_attrs.return_value = None
            self.mock_cache.is_track_unavailable.return_value = False
            self.mock_cache.is_path_unavailable.return_value = False
            self.mock_cache.is_no_replacement.return_value = False
            self.mock_cache.get_unavailable_video_ids.return_value = set()
            self.mock_fetcher = mock_fetcher.return_value
            self.mock_router = mock_router.return_value
            self.mock_file_handler = mock_file_handler.return_value
            self.mock_file_handler.get_recent_handles.return_value = []
            self.mock_metadata = mock_metadata.return_value
            self.mock_metadata.get_video_id.return_value = "video0"
            self.factories = {
                "thread_manager": mock_thread_manager,
                "yt_dlp": mock_yt_dlp_utils,
                "auth": mock_auth,
                "client": mock_client,
                "processor": mock_processor,
                "cache": mock_cache,
                "fetcher": mock_fetcher,
                "router": mock_router,
                "file_handler": mock_file_handler,
                "metadata": mock_metadata,
            }

            self.fs = YouTubeMusicFS(cache_dir=self.temp_dir, browser="brave")
        self.mount_logger = self.fs.logger
        self.fs.logger = logging.getLogger("test")

    def write_cached_audio(self, video_id, data, status="complete:141"):
        audio_dir = Path(self.temp_dir) / "audio"
        audio_dir.mkdir(parents=True, exist_ok=True)
        (audio_dir / f"{video_id}.m4a").write_bytes(data)
        (audio_dir / f"{video_id}.status").write_text(status)


class TestYouTubeMusicFS(YouTubeMusicFSTestCase):
    """Directory listing, attributes and the status file."""

    def test_mount_stops_when_authentication_fails(self):
        with (
            patch("ytmusicfs.filesystem.ThreadManager"),
            patch(
                "ytmusicfs.filesystem.YTMusicAuthAdapter",
                side_effect=ValueError("no cookies"),
            ) as auth,
            self.assertRaisesRegex(ValueError, "no cookies"),
        ):
            YouTubeMusicFS(cache_dir=self.temp_dir, browser="brave")

        self.assertEqual(auth.call_args.kwargs["browser"], "brave")

    def test_mount_wires_shared_client_cache_and_worker_dependencies(self):
        logger = self.mount_logger
        self.assertEqual(logger.name, "YTMusicFS")
        self.factories["thread_manager"].assert_called_once_with(logger=logger)
        self.factories["yt_dlp"].assert_called_once_with(
            thread_manager=self.mock_thread_manager, logger=logger
        )
        self.factories["auth"].assert_called_once_with(
            browser="brave", yt_dlp_utils=self.mock_yt_dlp_utils, logger=logger
        )
        auth = self.factories["auth"].return_value
        self.factories["client"].assert_called_once_with(
            auth_adapter=auth, logger=logger
        )
        self.assertIs(self.fs.auth_adapter, auth)
        self.assertIs(self.fs.oauth_adapter, auth)
        self.factories["cache"].assert_called_once_with(
            thread_manager=self.mock_thread_manager,
            cache_dir=self.temp_dir,
            logger=logger,
        )
        self.factories["processor"].assert_called_once_with(
            logger=logger, cache_manager=self.mock_cache
        )
        self.factories["fetcher"].assert_called_once_with(
            ContentFetcherDependencies(
                client=self.mock_client,
                processor=self.factories["processor"].return_value,
                cache=self.mock_cache,
                logger=logger,
                yt_dlp=self.mock_yt_dlp_utils,
                browser="brave",
            )
        )
        self.assertEqual(
            self.mock_fetcher.cache_directory_callback,
            self.fs._cache_directory_listing_with_attrs,
        )
        self.mock_router.set_fetcher.assert_called_once_with(self.mock_fetcher)
        self.mock_router.set_cache.assert_called_once_with(self.mock_cache)
        self.factories["metadata"].assert_called_once_with(
            cache=self.mock_cache,
            logger=logger,
            thread_manager=self.mock_thread_manager,
            content_fetcher=self.mock_fetcher,
        )

    def test_fuse_handler_receives_the_mount_stream_callbacks(self):
        self.factories["file_handler"].assert_called_once_with(
            FileHandlerDependencies(
                thread_manager=self.mock_thread_manager,
                cache_dir=self.temp_dir,
                cache=self.mock_cache,
                logger=self.mount_logger,
                yt_dlp=self.mock_yt_dlp_utils,
                browser="brave",
                update_file_size=self.fs._update_file_size,
                record_stat=self.fs._record_stat,
                get_file_size=self.fs._get_advertised_file_size,
                on_stream_unavailable=self.fs._auto_repair_on_stream_unavailable,
            )
        )

    def test_readdir_root_lists_library_and_metadata_dirs(self):
        result = self.fs.readdir("/", None)

        self.assertEqual(
            sorted(result),
            sorted([".", "..", "playlists", "liked_songs", "albums", ".ytmusicfs"]),
        )

    def test_listing_publishes_only_available_entries_and_preserves_fuse_attributes(
        self,
    ):
        parent = "/playlists/Mix"
        self.mock_cache.get_unavailable_video_ids.return_value = {"blocked"}
        self.mock_cache.get_many.return_value = {f"filesize:{parent}/Song.m4a": 1900}
        tracks = [
            {
                "filename": "Disc",
                "is_directory": True,
                "browseId": "album",
                "id": "generic",
                "playlistId": "playlist",
                "channelId": "channel",
            },
            {
                "filename": "Song.m4a",
                "videoId": "song",
                "duration_seconds": 42,
                "title": "Song",
            },
            {"filename": "Blocked.m4a", "videoId": "blocked"},
            {"videoId": "nameless"},
        ]

        with patch("ytmusicfs.filesystem.time.time", return_value=1234):
            self.fs._cache_directory_listing_with_attrs(parent, tracks)

        times = {"st_atime": 1234, "st_ctime": 1234, "st_mtime": 1234}
        expected = {
            "Disc": {
                **times,
                "st_mode": stat.S_IFDIR | 0o755,
                "st_nlink": 2,
                "st_size": 0,
                "browseId": "album",
                "id": "generic",
                "playlistId": "playlist",
                "channelId": "channel",
            },
            "Song.m4a": {
                **times,
                "st_mode": stat.S_IFREG | 0o644,
                "st_nlink": 1,
                "st_size": 1900,
                "videoId": "song",
            },
        }
        self.mock_cache.set_directory_listing_with_attrs.assert_called_once_with(
            parent, expected
        )
        self.mock_cache.get_many.assert_called_once_with(
            [f"filesize:{parent}/Song.m4a", f"filesize:{parent}/Blocked.m4a"]
        )
        key, names = self.mock_cache.set.call_args.args
        self.assertEqual(key, f"valid_files:{parent}")
        self.assertCountEqual(names, ["Disc", "Song.m4a"])
        self.mock_cache.mark_valid.assert_called_with(parent, is_directory=True)
        self.assertEqual(self.fs.getattr(f"{parent}/Song.m4a"), expected["Song.m4a"])

    def test_hot_readdir_does_not_route_or_call_external_clients(self):
        path = "/playlists/Mix"
        self.fs.hot_dir_entries[path] = ["song.m4a"]
        self.fs.hot_paths[f"{path}/song.m4a"] = HotPath(
            attrs={"videoId": "abc123"}, video_id="abc123"
        )
        self.mock_router.reset_mock()
        self.mock_fetcher.reset_mock()
        self.mock_client.reset_mock()
        self.mock_yt_dlp_utils.reset_mock()

        result = self.fs.readdir(path, None)

        self.assertEqual(result, [".", "..", "song.m4a"])
        self.mock_router.route.assert_not_called()
        self.mock_fetcher.fetch_playlist_content.assert_not_called()
        self.assertEqual(self.mock_client.method_calls, [])
        self.assertEqual(self.mock_yt_dlp_utils.method_calls, [])

    def test_hot_getattr_does_not_route_or_call_external_clients(self):
        path = "/playlists/Mix"
        self.fs.hot_paths[path] = HotPath(
            attrs={
                "st_mode": stat.S_IFDIR | 0o555,
                "st_nlink": 2,
                "st_size": 4096,
            }
        )
        self.mock_router.reset_mock()
        self.mock_fetcher.reset_mock()
        self.mock_client.reset_mock()
        self.mock_yt_dlp_utils.reset_mock()

        attrs = self.fs.getattr(path, None)

        self.assertEqual(attrs["st_size"], 4096)
        self.mock_router.validate_path.assert_not_called()
        self.mock_router.route.assert_not_called()
        self.assertEqual(self.mock_fetcher.method_calls, [])
        self.assertEqual(self.mock_client.method_calls, [])
        self.assertEqual(self.mock_yt_dlp_utils.method_calls, [])

    def test_status_file_is_listed_readable_and_reports_state(self):
        result = self.fs.readdir("/.ytmusicfs", None)
        attrs = self.fs.getattr("/.ytmusicfs/status.json")
        content = self.fs.read("/.ytmusicfs/status.json", 4096, 0, 0)

        self.assertEqual(result, [".", "..", "status.json"])
        self.assertEqual(attrs["st_mode"], stat.S_IFREG | 0o444)
        self.assertIn(b'"browser": "brave"', content)
        self.assertIn(b'"recent_handles"', content)
        self.assertIn(b'"profiler"', content)
        self.assertIn(b'"refresh"', content)
        self.assertIn(b'"stats"', content)

    def test_first_status_read_exposes_idle_state_and_empty_counters(self):
        expected_counters = [
            "open",
            "read",
            "getattr",
            "readdir",
            "getattr_hot_hits",
            "getattr_fallbacks",
            "readdir_hot_hits",
            "readdir_fallbacks",
            "video_id_hot_hits",
            "video_id_fallbacks",
            "getattr_total_ms",
            "readdir_total_ms",
            "read_total_ms",
            "stream_extractions",
            "probe_eof_skips",
            "range_416_eof",
            "background_downloads",
            "progressive_cache_writes",
            "range_cache_hits",
            "range_cache_writes",
            "unavailable_cache_hits",
            "precache_queued",
            "precache_started",
            "precache_completed",
            "precache_skipped",
            "precache_failed",
        ]
        self.mock_file_handler.get_recent_handles.return_value = [
            {"fh": 7, "path": "/song.m4a"}
        ]
        with patch("ytmusicfs.filesystem.time.time", return_value=1234.5):
            data = self.fs.read("/.ytmusicfs/status.json", 1 << 16, 0, 0)

        self.assertTrue(data.endswith(b"\n"))
        status = json.loads(data)
        self.assertEqual(list(status), sorted(status))
        self.assertEqual(
            set(status),
            {
                "version",
                "browser",
                "cache_dir",
                "generated_at",
                "stats",
                "timings",
                "profiler",
                "refresh",
                "recent_handles",
            },
        )
        self.assertEqual(status["version"], __version__)
        self.assertEqual(status["browser"], "brave")
        self.assertEqual(status["cache_dir"], self.temp_dir)
        self.assertEqual(status["generated_at"], 1234)
        self.assertEqual(status["stats"], dict.fromkeys(expected_counters, 0))
        self.assertEqual(
            status["timings"],
            {
                "getattr_avg_ms": 0.0,
                "readdir_avg_ms": 0.0,
                "read_avg_ms": 0.0,
            },
        )
        self.assertEqual(status["recent_handles"], [{"fh": 7, "path": "/song.m4a"}])
        self.assertEqual(
            status["refresh"],
            {
                "running": False,
                "phase": "idle",
                "last_started": None,
                "last_finished": None,
                "last_result": None,
                "backoffs": 0,
                "playlist_prefetch": {
                    "queued": 0,
                    "completed": 0,
                    "skipped": 0,
                    "failed": 0,
                    "current": None,
                },
            },
        )

    def test_status_tracks_elapsed_read_time_even_when_the_read_fails(self):
        path = "/liked_songs/Track.m4a"
        now = 100.0

        def read_track(*_args):
            nonlocal now
            now += 0.125
            if self.mock_file_handler.read.call_count > 1:
                raise OSError(errno.EIO, "offline")
            return b"ok"

        self.mock_file_handler.read.side_effect = read_track
        with patch("ytmusicfs.filesystem.time.time", side_effect=lambda: now):
            self.assertEqual(self.fs.read(path, 2, 0, 7), b"ok")
            with self.assertRaises(FuseOSError):
                self.fs.read(path, 2, 2, 7)
            status = json.loads(self.fs.read("/.ytmusicfs/status.json", 4096, 0, 0))

        self.assertEqual(status["stats"]["read"], 2)
        self.assertEqual(status["stats"]["read_total_ms"], 250)
        self.assertEqual(status["timings"]["read_avg_ms"], 125)
        self.assertEqual(self.fs.last_fs_activity, 100.125)

    def test_status_file_read_honours_offset_and_size(self):
        full = self.fs.read("/.ytmusicfs/status.json", 1 << 16, 0, 0)

        self.assertEqual(self.fs.read("/.ytmusicfs/status.json", 5, 3, 0), full[3:8])

    def test_status_counts_filesystem_operations(self):
        self.fs.readdir("/", None)
        self.fs.getattr("/", None)
        self.fs.open("/.ytmusicfs/status.json", os.O_RDONLY)
        self.fs.read("/.ytmusicfs/status.json", 4096, 0, 0)

        status = self.fs.read("/.ytmusicfs/status.json", 4096, 0, 0)

        self.assertIn(b'"readdir": 1', status)
        self.assertIn(b'"getattr": 1', status)
        self.assertIn(b'"open": 0', status)
        self.assertIn(b'"read": 0', status)

    def test_status_profiler_summarizes_hot_hit_rates(self):
        self.fs.stats.update(
            {
                "getattr_hot_hits": 3,
                "getattr_fallbacks": 1,
                "readdir_hot_hits": 1,
                "readdir_fallbacks": 1,
                "video_id_hot_hits": 2,
                "video_id_fallbacks": 5,
                "getattr": 5,
                "getattr_total_ms": 40,
                "readdir": 4,
                "readdir_total_ms": 9,
                "read": 3,
                "read_total_ms": 4,
                "stream_extractions": 2,
                "probe_eof_skips": 3,
                "range_416_eof": 7,
            }
        )
        self.fs.precache_queue.append(("/liked_songs/next.m4a", "v"))
        self.fs.precache_worker_running = True

        status = json.loads(self.fs.read("/.ytmusicfs/status.json", 4096, 0, 0))

        self.assertEqual(
            status["timings"],
            {
                "getattr_avg_ms": 8.0,
                "readdir_avg_ms": 2.25,
                "read_avg_ms": 1.333,
            },
        )
        self.assertEqual(
            status["profiler"],
            {
                "getattr_hot_hit_rate": 0.75,
                "readdir_hot_hit_rate": 0.5,
                "video_id_hot_hit_rate": 0.286,
                "stream_extractions": 2,
                "probe_eof_skips": 3,
                "range_416_eof": 7,
                "precache_queue_depth": 1,
                "precache_active": True,
                "slowest_operation": "getattr_avg_ms",
            },
        )

    def test_profiler_defaults_missing_metrics_to_zero(self):
        self.fs.stats.clear()
        summary = json.loads(self.fs.read("/.ytmusicfs/status.json", 4096, 0, 0))[
            "profiler"
        ]

        self.assertEqual(summary["getattr_hot_hit_rate"], 0.0)
        self.assertEqual(summary["readdir_hot_hit_rate"], 0.0)
        self.assertEqual(summary["video_id_hot_hit_rate"], 0.0)
        for metric in (
            "probe_eof_skips",
            "range_416_eof",
            "stream_extractions",
            "precache_queue_depth",
        ):
            self.assertEqual(summary[metric], 0)
        self.assertIs(summary["precache_active"], False)

    def test_status_reports_rates_when_only_one_counter_has_been_recorded(self):
        for suffix, rate in (("fallbacks", 0.0), ("hot_hits", 1.0)):
            with self.subTest(counter=suffix):
                paths = ("getattr", "readdir", "video_id")
                self.fs.stats = {f"{path}_{suffix}": 3 for path in paths}

                status = json.loads(self.fs.read("/.ytmusicfs/status.json", 4096, 0, 0))

                for name in paths:
                    self.assertEqual(status["profiler"][f"{name}_hot_hit_rate"], rate)

    def test_status_average_is_zero_without_numeric_count_and_total(self):
        average = YouTubeMusicFS._average_ms

        self.assertEqual(
            average({"read": 4, "read_total_ms": 10}, "read_total_ms", "read"), 2.5
        )
        self.assertEqual(
            average({"read": 0, "read_total_ms": 10}, "read_total_ms", "read"), 0.0
        )
        self.assertEqual(
            average({"read": 2, "read_total_ms": "x"}, "read_total_ms", "read"), 0.0
        )
        self.assertEqual(average({"read": 2}, "read_total_ms", "read"), 0.0)
        self.assertEqual(average({"read_total_ms": 10}, "read_total_ms", "read"), 0.0)
        self.assertEqual(
            math.copysign(1, average({"read": -2}, "read_total_ms", "read")), -1
        )

    def test_status_reports_first_operation_after_counters_are_reset(self):
        self.fs.stats.clear()
        self.mock_file_handler.read.return_value = b"audio"
        with patch("ytmusicfs.filesystem.time.time", side_effect=[10, 10, 10.025, 11]):
            data = self.fs.read("/liked_songs/Track.m4a", 5, 0, 42)
            status = json.loads(self.fs.read("/.ytmusicfs/status.json", 4096, 0, 0))

        self.assertEqual(data, b"audio")
        self.assertEqual(status["stats"]["read"], 1)
        self.assertEqual(status["timings"]["read_avg_ms"], 25.0)

    def test_status_file_size_stays_stable_while_reading(self):
        attrs = self.fs.getattr("/.ytmusicfs/status.json")
        content = self.fs.read("/.ytmusicfs/status.json", attrs["st_size"], 0, 0)

        self.assertEqual(len(content), attrs["st_size"])

    def test_readdir_playlists_root_lists_registry_entries(self):
        self.mock_fetcher.readdir_playlist_by_type.return_value = [
            ".",
            "..",
            "my_playlist",
            "workout_mix",
        ]

        result = self.fs.readdir("/playlists", None)

        self.assertEqual(result, [".", "..", "my_playlist", "workout_mix"])
        self.mock_fetcher.readdir_playlist_by_type.assert_called_once_with(
            "playlist", "/playlists"
        )

    def test_readdir_uncached_playlist_routes_through_router(self):
        playlist_path = "/playlists/my_playlist"
        self.mock_router.validate_path.return_value = True
        self.mock_router.route.return_value = [".", "..", "song1.m4a", "song2.m4a"]

        result = self.fs.readdir(playlist_path, None)

        self.assertEqual(result, [".", "..", "song1.m4a", "song2.m4a"])
        self.mock_router.route.assert_called_once_with(playlist_path)

    def test_readdir_routed_listing_marks_children_valid(self):
        playlist_path = "/playlists/my_playlist"
        self.mock_router.validate_path.return_value = True
        self.mock_router.route.return_value = [".", "..", "a.m4a"]

        self.fs.readdir(playlist_path, None)

        self.mock_cache.mark_valid.assert_any_call(playlist_path, is_directory=True)
        self.mock_cache.set.assert_any_call(f"valid_files:{playlist_path}", ["a.m4a"])
        self.mock_thread_manager.submit_task.assert_any_call(
            "io",
            self.mock_cache.set_batch,
            {f"path_valid:{playlist_path}/a.m4a": True},
        )

    def test_readdir_empty_routed_listing_is_not_cached(self):
        playlist_path = "/playlists/empty"
        self.mock_router.validate_path.return_value = True
        self.mock_router.route.return_value = [".", ".."]
        self.mock_cache.mark_valid.reset_mock()

        self.assertEqual(self.fs.readdir(playlist_path, None), [".", ".."])

        self.mock_cache.mark_valid.assert_not_called()
        self.mock_cache.set.assert_not_called()

    def test_readdir_rejected_path_returns_empty_listing(self):
        self.mock_router.validate_path.return_value = False

        with self.assertNoLogs("test", level="WARNING"):
            self.assertEqual(self.fs.readdir("/playlists/nope", None), [".", ".."])
        self.mock_router.validate_path.assert_called_once_with("/playlists/nope")
        self.mock_router.route.assert_not_called()

    def test_readdir_router_error_returns_empty_listing(self):
        self.mock_router.validate_path.return_value = True
        self.mock_router.route.side_effect = RuntimeError("boom")

        self.assertEqual(self.fs.readdir("/playlists/broken", None), [".", ".."])

    def test_readdir_of_file_or_hidden_path_returns_empty_listing(self):
        self.mock_cache.get_entry_type.side_effect = lambda path: (
            "file" if path.endswith(".m4a") else None
        )

        self.assertEqual(self.fs.readdir("/liked_songs/a.m4a", None), [".", ".."])
        self.assertEqual(self.fs.readdir("/playlists/.hidden", None), [".", ".."])
        self.mock_router.validate_path.assert_not_called()
        self.mock_router.route.assert_not_called()

    def test_readdir_uses_persisted_listing_and_publishes_it_hot(self):
        directory = "/playlists/my_playlist"
        now = 100.0

        def read_listing(key):
            nonlocal now
            if key == f"{directory}_listing_with_attrs":
                now += 0.125
                return {"a.m4a": {"videoId": "va", "st_size": 1}}
            return None

        self.mock_cache.get.side_effect = read_listing
        with patch("ytmusicfs.filesystem.time.time", side_effect=lambda: now):
            self.assertEqual(self.fs.readdir(directory), [".", "..", "a.m4a"])
            now += 10
            self.assertEqual(self.fs.readdir(directory), [".", "..", "a.m4a"])
            status = json.loads(self.fs.read("/.ytmusicfs/status.json", 4096, 0, 0))

        self.assertEqual(self.fs.hot_dir_entries[directory], ["a.m4a"])
        self.assertEqual(self.fs.hot_paths[f"{directory}/a.m4a"].video_id, "va")
        self.assertEqual(status["stats"]["readdir_fallbacks"], 1)
        self.assertEqual(status["stats"]["readdir_hot_hits"], 1)
        self.assertEqual(status["timings"]["readdir_avg_ms"], 62.5)
        self.assertEqual(list(self.fs.precache_queue), [(f"{directory}/a.m4a", "va")])

    def test_restored_listings_prime_all_library_roots_and_ignore_invalid_rows(self):
        files = {"Early.m4a": {"videoId": "known"}}
        lists = {"/liked_songs": files, "/playlists": ["invalid"], "/albums": {}}
        get_listing = self.mock_cache.get_directory_listing_with_attrs
        get_listing.side_effect = lists.get

        self.fs._prime_hot_metadata_from_cache()

        self.assertEqual(
            get_listing.call_args_list[-3:],
            [call("/liked_songs"), call("/playlists"), call("/albums")],
        )
        self.assertEqual(self.fs.hot_paths["/liked_songs/Early.m4a"].video_id, "known")
        self.assertNotIn("/playlists", self.fs.hot_dir_entries)
        self.assertNotIn("/albums", self.fs.hot_dir_entries)

    def test_readdir_filters_unavailable_tracks_from_cached_listing(self):
        directory = "/playlists/my_playlist"
        self.mock_cache.get.return_value = {
            "good.m4a": {"videoId": "good"},
            "bad.m4a": {"videoId": "bad"},
        }
        self.mock_cache.get_unavailable_video_ids.return_value = {"bad"}

        result = self.fs.readdir(directory, None)

        self.assertEqual(result, [".", "..", "good.m4a"])
        self.mock_cache.is_track_unavailable.assert_not_called()

    def test_prime_hot_metadata_loads_cached_root_listings(self):
        self.mock_cache.get_directory_listing_with_attrs.side_effect = lambda path: (
            {".": {}, "a.m4a": {"videoId": "va", "st_size": 7}}
            if path == "/liked_songs"
            else None
        )

        self.fs._prime_hot_metadata_from_cache()

        self.assertEqual(self.fs.hot_dir_entries, {"/liked_songs": ["a.m4a"]})
        self.assertEqual(self.fs.hot_paths["/liked_songs/a.m4a"].video_id, "va")
        self.assertEqual(self.fs.readdir("/liked_songs"), [".", "..", "a.m4a"])

    def test_dynamic_routes_fetch_content_by_registry_id(self):
        routes = {
            args[0]: args[1]
            for args, _ in self.mock_router.register_dynamic.call_args_list
        }
        static_routes = {
            args[0]: args[1] for args, _ in self.mock_router.register.call_args_list
        }
        self.mock_fetcher.get_playlist_id_from_name.side_effect = (
            lambda name, kind: f"{kind}:{name}"
        )
        self.mock_fetcher.fetch_playlist_content.return_value = ["a.m4a"]
        self.mock_fetcher.readdir_playlist_by_type.return_value = [".", "..", "X"]

        self.assertEqual(
            routes["/playlists/*"]("/playlists/Mix", "Mix"), [".", "..", "a.m4a"]
        )
        self.assertEqual(routes["/albums/*"]("/albums/LP", "LP"), [".", "..", "a.m4a"])
        self.assertEqual(
            static_routes["/"](), [".", "..", "playlists", "liked_songs", "albums"]
        )
        for root, kind in YouTubeMusicFS.LIBRARY_ROOTS.items():
            self.assertEqual(static_routes[root](), [".", "..", "X"])
            self.mock_fetcher.readdir_playlist_by_type.assert_called_with(kind, root)
        self.mock_fetcher.fetch_playlist_content.assert_has_calls(
            [
                call("playlist:Mix", "/playlists/Mix"),
                call("album:LP", "/albums/LP"),
            ]
        )

    def test_getattr_playlist_directory_does_not_rewrite_cached_attrs(self):
        self.mock_router.validate_path.return_value = True
        self.mock_cache.get_directory_listing_with_attrs.return_value = {
            "my_playlist": {"st_mode": stat.S_IFDIR | 0o555}
        }

        with patch("ytmusicfs.filesystem.time.time", return_value=100):
            attrs = self.fs.getattr("/playlists/my_playlist")
            self.assertIs(self.fs.getattr("/playlists/my_playlist"), attrs)

        self.assertEqual(attrs["st_mode"], stat.S_IFDIR | 0o555)
        self.assertEqual(attrs["st_nlink"], 2)
        self.assertEqual(attrs["st_size"], 4096)
        self.mock_router.validate_path.assert_called_once_with("/playlists/my_playlist")
        self.assertEqual(
            self.mock_cache.get_directory_listing_with_attrs.call_args,
            call("/playlists"),
        )
        self.mock_cache.update_file_attrs_in_parent_dir.assert_not_called()
        self.assertNotIn(
            call("/playlists/my_playlist", is_directory=True),
            self.mock_cache.mark_valid.mock_calls,
        )

    def test_getattr_album_needs_a_parent_listing_before_returning_directory_attrs(
        self,
    ):
        path = "/albums/Undiscovered"
        self.mock_router.validate_path.return_value = True
        self.mock_cache.get_directory_listing_with_attrs.return_value = None

        with self.assertRaises(FuseOSError) as missing:
            self.fs.getattr(path)

        self.assertEqual(missing.exception.errno, errno.ENOENT)
        self.assertEqual(
            self.mock_cache.get_directory_listing_with_attrs.call_args, call("/albums")
        )

    def test_getattr_playlist_in_empty_library_raises_enoent(self):
        # An empty /playlists listing is never cached, so it stays None.
        self.mock_router.validate_path.return_value = True

        with (
            patch.object(self.fs, "readdir", return_value=[".", ".."]) as readdir,
            self.assertRaises(FuseOSError) as context,
        ):
            self.fs.getattr("/playlists/Made Up")

        readdir.assert_called_once_with("/playlists")
        self.assertEqual(context.exception.errno, errno.ENOENT)

    def test_getattr_unknown_playlist_directory_raises_enoent(self):
        self.mock_router.validate_path.return_value = False

        with self.assertRaises(FuseOSError) as cm:
            self.fs.getattr("/playlists/missing")

        self.assertEqual(cm.exception.errno, errno.ENOENT)

    def test_getattr_root_returns_directory_attrs(self):
        current_time = time.time()
        with patch("time.time", return_value=current_time):
            attrs = self.fs.getattr("/", None)

        self.assertTrue(stat.S_ISDIR(attrs["st_mode"]))
        self.assertEqual(attrs["st_nlink"], 2)
        self.assertTrue(attrs["st_mode"] & stat.S_IRUSR)
        self.assertTrue(attrs["st_mode"] & stat.S_IXUSR)
        self.assertEqual(attrs["st_size"], 4096)
        self.assertEqual(attrs["st_ctime"], current_time)
        self.assertEqual(attrs["st_mtime"], current_time)
        self.assertEqual(attrs["st_atime"], current_time)
        self.mock_cache.mark_valid.assert_any_call("/", is_directory=True)

    def test_getattr_unknown_path_raises_enoent(self):
        self.mock_router.validate_path.return_value = False

        with self.assertRaises(FuseOSError) as context:
            self.fs.getattr("/nonexistent", None)

        self.assertEqual(context.exception.args[0], errno.ENOENT)
        self.assertIsNone(context.exception.__cause__)
        self.mock_router.validate_path.assert_called_once_with("/nonexistent")

    def test_getattr_unexpected_error_raises_enoent(self):
        upstream = OSError(errno.ENOENT, "router lost its entry")
        self.mock_router.validate_path.side_effect = upstream

        with self.assertRaises(FuseOSError) as cm:
            self.fs.getattr("/liked_songs/sub", None)

        self.assertEqual(cm.exception.errno, errno.ENOENT)
        self.assertIs(cm.exception.__cause__, upstream)

    def test_getattr_routed_directory_is_marked_valid_and_cached(self):
        self.mock_router.validate_path.return_value = True

        attrs = self.fs.getattr("/liked_songs/sub", None)

        self.assertTrue(stat.S_ISDIR(attrs["st_mode"]))
        self.mock_cache.mark_valid.assert_any_call(
            "/liked_songs/sub", is_directory=True
        )
        self.mock_cache.update_file_attrs_in_parent_dir.assert_called_once_with(
            "/liked_songs/sub", attrs
        )

    def test_getattr_cached_file_returns_parent_listing_attrs(self):
        file_path = "/playlists/my_playlist/song.m4a"
        self.mock_cache.get_file_attrs_from_parent_dir.return_value = {
            "st_mode": stat.S_IFREG | 0o444,
            "st_nlink": 1,
            "st_size": 1024 * 1024,
        }

        attrs = self.fs.getattr(file_path, None)

        self.assertTrue(stat.S_ISREG(attrs["st_mode"]))
        self.assertEqual(attrs["st_nlink"], 1)
        self.assertEqual(attrs["st_size"], 1024 * 1024)
        self.assertEqual(self.fs.stats["getattr_fallbacks"], 1)
        self.mock_cache.get_file_attrs_from_parent_dir.assert_called_once_with(
            file_path
        )

    def test_getattr_audio_resolves_video_id_from_hot_path(self):
        file_path = "/liked_songs/song.m4a"
        self.fs.hot_paths[file_path] = HotPath(video_id="hot1")
        self.mock_cache.get_file_attrs_from_parent_dir.return_value = {
            "st_mode": stat.S_IFREG | 0o444,
            "st_size": 10,
        }

        self.fs.getattr(file_path, None)

        self.mock_cache.is_track_unavailable.assert_called_with("hot1")
        self.mock_metadata.get_video_id.assert_not_called()
        self.assertGreaterEqual(self.fs.stats["video_id_hot_hits"], 1)

    def test_getattr_uncached_audio_uses_duration_estimate(self):
        file_path = "/liked_songs/song.m4a"
        self.mock_router.validate_path.return_value = True
        self.mock_metadata.get_video_id.return_value = "abc123"
        self.mock_cache.get_duration.return_value = 180

        attrs = self.fs.getattr(file_path, None)

        self.mock_metadata.get_video_id.assert_called_with(file_path)
        self.mock_cache.get_duration.assert_called_once_with("abc123")
        self.assertEqual(attrs["st_size"], 180 * self.fs.ESTIMATED_BYTES_PER_SECOND)
        self.mock_cache.mark_valid.assert_any_call(file_path, is_directory=False)

    def test_getattr_uses_the_resolved_video_and_real_size_without_a_second_lookup(
        self,
    ):
        path = "/liked_songs/song.m4a"
        self.mock_router.validate_path.return_value = True
        self.mock_metadata.get_video_id.return_value = "vid"
        self.write_cached_audio("vid", b"audio")

        self.assertEqual(self.fs.getattr(path)["st_size"], 5)

        self.mock_metadata.get_video_id.assert_called_once_with(path)
        self.mock_cache.get_duration.assert_called_once_with("vid")
        self.assertEqual(self.fs.stats["video_id_fallbacks"], 1)

    def test_getattr_uncached_audio_without_duration_uses_minimum_size(self):
        self.mock_router.validate_path.return_value = True

        attrs = self.fs.getattr("/liked_songs/song.m4a", None)

        self.assertEqual(attrs["st_size"], self.fs.MIN_AUDIO_SIZE)

    def test_getattr_rejects_unavailable_audio_before_cooldown_cache(self):
        file_path = "/liked_songs/song.m4a"
        self.fs.last_access_results[f"getattr:{file_path}"] = {
            "st_mode": stat.S_IFREG | 0o644,
            "st_size": 123,
        }
        self.fs.last_access_time[f"getattr:{file_path}"] = time.time()
        self.mock_metadata.get_video_id.return_value = "abc123"
        self.mock_cache.is_track_unavailable.return_value = True

        with self.assertRaises(FuseOSError) as cm:
            self.fs.getattr(file_path, None)

        self.assertEqual(cm.exception.errno, errno.ENOENT)

    def test_getattr_rejects_unavailable_path_before_stale_attr_cache(self):
        file_path = "/liked_songs/song.m4a"
        self.mock_cache.is_path_unavailable.return_value = True

        with self.assertRaises(FuseOSError) as cm:
            self.fs.getattr(file_path, None)

        self.assertEqual(cm.exception.errno, errno.ENOENT)
        self.mock_cache.is_path_unavailable.assert_called_once_with(file_path)
        self.mock_cache.get_file_attrs_from_parent_dir.assert_not_called()

    def test_getattr_uses_cached_attributes_when_the_audio_id_is_missing(self):
        path = "/liked_songs/old.m4a"
        self.mock_metadata.get_video_id.side_effect = OSError(errno.ENOENT, "moved")
        self.mock_cache.get_directory_listing_with_attrs.return_value = {"old.m4a": {}}
        self.mock_cache.get_file_attrs_from_parent_dir.return_value = {
            "st_mode": stat.S_IFREG | 0o444,
            "st_size": 7,
        }

        self.assertEqual(self.fs.getattr(path)["st_size"], 7)

        self.mock_cache.is_track_unavailable.assert_not_called()
        self.mock_router.validate_path.assert_not_called()

    def test_getattr_keeps_static_entries_and_their_cooldown_results_separate(self):
        self.mock_cache.mark_valid.reset_mock()
        with (
            patch("ytmusicfs.filesystem.time.time", return_value=100),
            patch("ytmusicfs.filesystem.os.getuid", return_value=1234),
            patch("ytmusicfs.filesystem.os.getgid", return_value=2345),
        ):
            root = self.fs.getattr("/")
            library = self.fs.getattr("/albums")
            metadata = self.fs.getattr("/.ytmusicfs")
            status = self.fs.getattr("/.ytmusicfs/status.json")
            self.assertIs(self.fs.getattr("/"), root)
            self.assertIs(self.fs.getattr("/.ytmusicfs/status.json"), status)

        for attrs in (root, library, metadata):
            self.assertTrue(stat.S_ISDIR(attrs["st_mode"]))
            self.assertEqual((attrs["st_uid"], attrs["st_gid"]), (1234, 2345))
        self.assertTrue(stat.S_ISREG(status["st_mode"]))
        self.assertEqual(status["st_nlink"], 1)
        self.assertEqual(
            self.mock_cache.mark_valid.call_args_list,
            [call("/", is_directory=True), call("/albums", is_directory=True)],
        )
        self.mock_router.validate_path.assert_not_called()

    def test_getattr_records_slow_cache_lookups_in_the_status_file(self):
        hot = "/liked_songs/hot.m4a"
        cold = "/liked_songs/cold.m4a"
        self.fs.hot_paths[hot] = HotPath(attrs={"st_size": 11})
        self.mock_cache.get_file_attrs_from_parent_dir.return_value = {"st_size": 22}
        now = 100.0

        def locate(_path):
            nonlocal now
            now += 0.125
            return "video0"

        self.mock_metadata.get_video_id.side_effect = locate
        with (
            patch("ytmusicfs.filesystem.time.time", side_effect=lambda: now),
            self.assertLogs("test", level="INFO") as logs,
        ):
            self.assertEqual(self.fs.getattr(hot)["st_size"], 11)
            self.assertEqual(self.fs.getattr(cold)["st_size"], 22)
            status = json.loads(self.fs.read("/.ytmusicfs/status.json", 4096, 0, 0))

        self.assertIn(f"getattr for {hot} took ", "\n".join(logs.output))
        self.assertIn(f"getattr for {cold} took ", "\n".join(logs.output))
        self.assertTrue(logs.output[0].endswith("(hot cache)"))
        self.assertTrue(logs.output[1].endswith("(cache)"))
        self.assertEqual(status["timings"]["getattr_avg_ms"], 250.0)
        self.assertEqual(status["profiler"]["getattr_hot_hit_rate"], 0.5)

    def test_getattr_audio_uses_cached_real_size(self):
        file_path = "/liked_songs/song.m4a"
        self.mock_cache.get.side_effect = {f"filesize:{file_path}": 12345}.get
        self.mock_router.validate_path.return_value = True

        now = 100.0

        def validate(path):
            nonlocal now
            self.assertEqual(path, file_path)
            now += 0.25
            return True

        self.mock_router.validate_path.side_effect = validate
        with (
            patch("ytmusicfs.filesystem.time.time", side_effect=lambda: now),
            self.assertLogs("test", level="INFO") as logs,
        ):
            attrs = self.fs.getattr(file_path)
            self.assertIs(self.fs.getattr(file_path), attrs)

        self.assertEqual(attrs["st_size"], 12345)
        self.assertEqual(len(logs.output), 1)
        self.assertIn(f"getattr for {file_path} took", logs.output[0])
        self.assertTrue(logs.output[0].endswith("(router)"))

    def test_routed_file_attributes_retry_once_when_initial_metadata_is_missing(self):
        path = "/liked_songs/restored.m4a"
        self.mock_router.validate_path.return_value = True
        self.mock_cache.get_directory_listing_with_attrs.return_value = {}
        self.mock_metadata.get_video_id.side_effect = [
            OSError(errno.ENOENT, "metadata not loaded"),
            "restored",
        ]
        self.mock_cache.get_duration.return_value = 52

        attrs = self.fs.getattr(path)

        self.assertTrue(stat.S_ISREG(attrs["st_mode"]))
        self.assertEqual(
            self.mock_metadata.get_video_id.call_args_list, [call(path)] * 2
        )
        self.mock_cache.get_duration.assert_called_once_with("restored")

    def test_getattr_audio_prefers_complete_cached_audio_size(self):
        file_path = "/liked_songs/song.m4a"
        video_id = "complete999"
        self.write_cached_audio(video_id, b"a" * 200)
        self.mock_cache.get_file_attrs_from_parent_dir.return_value = {
            "st_mode": stat.S_IFREG | 0o444,
            "st_nlink": 1,
            "st_size": 100,
        }
        self.mock_cache.get.return_value = 100
        self.mock_metadata.get_video_id.return_value = video_id

        attrs = self.fs.getattr(file_path, None)

        self.assertEqual(attrs["st_size"], 200)

    def test_slow_getattr_is_logged(self):
        self.fs.logger = Mock()

        with patch("ytmusicfs.filesystem.time.time", return_value=0.1):
            self.fs._log_slow_getattr("/a", -1, "cache")
            self.fs._log_slow_getattr("/b", 0, "cache")

        self.fs.logger.info.assert_called_once()

    def test_update_file_size_updates_hot_attrs_and_getattr_cache(self):
        file_path = "/liked_songs/song.m4a"
        self.fs.hot_paths[file_path] = HotPath(
            attrs={"st_size": 100, "videoId": "abc123"}, video_id="abc123"
        )
        self.fs.last_access_results[f"getattr:{file_path}"] = {"st_size": 100}

        with patch("ytmusicfs.filesystem.time.time", return_value=1234):
            self.fs._update_file_size(file_path, 200)
            self.fs._update_file_size(file_path, 200)

        reported = {
            "st_mode": stat.S_IFREG | 0o644,
            "st_nlink": 1,
            "st_size": 200,
            "st_atime": 1234,
            "st_ctime": 1234,
            "st_mtime": 1234,
        }
        self.mock_cache.set.assert_called_once_with(f"filesize:{file_path}", 200)
        self.mock_cache.update_file_attrs_in_parent_dir.assert_called_once_with(
            file_path, reported
        )
        self.assertEqual(
            self.fs.hot_paths[file_path].attrs, {**reported, "videoId": "abc123"}
        )
        self.assertNotIn(f"getattr:{file_path}", self.fs.last_access_results)

    def test_cached_listing_uses_duration_estimate(self):
        self.fs._cache_directory_listing_with_attrs(
            "/liked_songs",
            [
                {
                    "filename": "song.m4a",
                    "videoId": "abc123",
                    "duration_seconds": 9999,
                }
            ],
        )

        listing = self.mock_cache.set_directory_listing_with_attrs.call_args.args[1]
        self.assertEqual(
            listing["song.m4a"]["st_size"],
            9999 * self.fs.ESTIMATED_BYTES_PER_SECOND,
        )

    def test_cached_listing_does_not_reuse_old_parent_size_estimate(self):
        self.mock_cache.get_file_attrs_from_parent_dir.return_value = {
            "st_size": self.fs.MIN_AUDIO_SIZE
        }

        self.fs._cache_directory_listing_with_attrs(
            "/liked_songs",
            [
                {
                    "filename": "song.m4a",
                    "videoId": "abc123",
                    "duration_seconds": 180,
                }
            ],
        )

        listing = self.mock_cache.set_directory_listing_with_attrs.call_args.args[1]
        self.assertEqual(
            listing["song.m4a"]["st_size"],
            180 * self.fs.ESTIMATED_BYTES_PER_SECOND,
        )

    def test_cached_listing_sizes_prefer_complete_audio_then_known_size(self):
        self.write_cached_audio("done", b"x" * 42)
        self.mock_cache.get_many.return_value = {
            "filesize:/liked_songs/known.m4a": 777,
        }

        self.fs._cache_directory_listing_with_attrs(
            "/liked_songs",
            [
                {"filename": "done.m4a", "videoId": "done", "duration_seconds": 60},
                {"filename": "known.m4a", "videoId": "known", "duration_seconds": 60},
                {"filename": "bare.m4a"},
            ],
        )

        listing = self.mock_cache.set_directory_listing_with_attrs.call_args.args[1]
        self.assertEqual(listing["done.m4a"]["st_size"], 42)
        self.assertEqual(listing["known.m4a"]["st_size"], 777)
        self.assertEqual(listing["bare.m4a"]["st_size"], self.fs.MIN_AUDIO_SIZE)

    def test_cached_listing_skips_unavailable_and_nameless_tracks(self):
        self.mock_cache.get_unavailable_video_ids.return_value = {"dead"}

        self.fs._cache_directory_listing_with_attrs(
            "/albums",
            [
                {"filename": "dead.m4a", "videoId": "dead"},
                {"videoId": "noname"},
                {"filename": "LP", "is_directory": True, "browseId": "MPRE1"},
            ],
        )

        listing = self.mock_cache.set_directory_listing_with_attrs.call_args.args[1]
        self.assertEqual(list(listing), ["LP"])
        self.assertTrue(stat.S_ISDIR(listing["LP"]["st_mode"]))
        self.assertEqual(listing["LP"]["browseId"], "MPRE1")
        self.mock_cache.set.assert_called_once_with("valid_files:/albums", ["LP"])
        self.assertEqual(self.fs.hot_dir_entries["/albums"], ["LP"])
        self.assertIsNone(self.fs.hot_paths["/albums/LP"].video_id)

    def test_cached_listing_never_looks_up_audio_files_for_invalid_video_ids(self):
        directory = "/liked_songs"
        tracks = [
            {"filename": "Empty.m4a", "videoId": ""},
            {"filename": "Number.m4a", "videoId": 17},
        ]
        for impossible_id in ("", "17"):
            self.write_cached_audio(impossible_id, b"wrong")

        self.fs._cache_directory_listing_with_attrs(directory, tracks)
        self.fs._update_hot_metadata(
            directory,
            {
                ".": {},
                "..": {},
                "Empty.m4a": {"videoId": ""},
                "Number.m4a": {"videoId": 17},
            },
        )

        attrs = self.mock_cache.set_directory_listing_with_attrs.call_args.args[1]
        self.assertGreater(attrs["Empty.m4a"]["st_size"], 5)
        self.assertGreater(attrs["Number.m4a"]["st_size"], 5)
        self.assertEqual(
            self.fs.readdir(directory), [".", "..", "Empty.m4a", "Number.m4a"]
        )
        self.assertIsNone(self.fs.hot_paths[f"{directory}/Empty.m4a"].video_id)
        self.assertIsNone(self.fs.hot_paths[f"{directory}/Number.m4a"].video_id)
        self.assertNotIn(f"{directory}/..", self.fs.hot_paths)

    def test_listing_with_only_directories_does_not_query_for_audio_sizes(self):
        self.fs._cache_directory_listing_with_attrs(
            "/albums", [{"filename": "Only Folder", "is_directory": True}]
        )

        self.assertEqual(self.fs.readdir("/albums"), [".", "..", "Only Folder"])
        self.mock_cache.get_many.assert_not_called()

    def test_hot_readdir_tolerates_one_missing_metadata_record(self):
        directory = "/playlists/Mix"
        self.fs.hot_dir_entries[directory] = ["Gone.m4a", "Remaining.m4a"]
        self.fs.hot_paths[f"{directory}/Remaining.m4a"] = HotPath(
            video_id="still-valid"
        )

        self.assertEqual(
            self.fs.readdir(directory), [".", "..", "Gone.m4a", "Remaining.m4a"]
        )
        self.mock_router.route.assert_not_called()

    def test_mkdir_and_rmdir_are_not_permitted(self):
        for operation, reason in (
            (
                lambda: self.fs.mkdir("/playlists/new", 0o755),
                "Directory creation not supported",
            ),
            (
                lambda: self.fs.rmdir("/playlists/old"),
                "Directory removal not supported",
            ),
        ):
            with self.assertRaises(OSError) as cm:
                operation()
            self.assertEqual(cm.exception.errno, errno.EPERM)
            self.assertEqual(cm.exception.strerror, reason)

    def test_mount_publishes_each_static_library_directory(self):
        self.assertEqual(
            self.mock_cache.mark_valid.call_args_list,
            [
                call("/", is_directory=True),
                call("/playlists", is_directory=True),
                call("/albums", is_directory=True),
                call("/liked_songs", is_directory=True),
            ],
        )

    def test_destroy_releases_resources_even_when_each_step_fails(self):
        self.mock_yt_dlp_utils.cleanup.side_effect = RuntimeError("a")
        self.mock_thread_manager.shutdown.side_effect = RuntimeError("b")
        self.mock_cache.close.side_effect = RuntimeError("c")

        self.fs.destroy("/mnt")

        self.mock_yt_dlp_utils.cleanup.assert_called_once_with()
        self.mock_thread_manager.shutdown.assert_called_once_with(
            wait=True, timeout=10.0
        )
        self.mock_cache.close.assert_called_once_with()

    def test_destroy_skips_missing_components(self):
        self.fs.yt_dlp_utils = None
        self.fs.thread_manager = None
        self.fs.cache = None

        with self.assertNoLogs("test", level="ERROR"):
            self.fs.destroy("/mnt")

    @contextmanager
    def patched_mount(self):
        """Fake FUSE, the filesystem class, the fuse logger, and user 1234:2345."""
        with (
            patch("ytmusicfs.filesystem.FUSE") as fuse,
            patch("ytmusicfs.filesystem.YouTubeMusicFS", autospec=True) as fs_class,
            patch("ytmusicfs.filesystem.os.getuid", return_value=1234),
            patch("ytmusicfs.filesystem.os.getgid", return_value=2345),
            patch.object(logging.getLogger("fuse"), "setLevel") as set_fuse_log_level,
        ):
            yield SimpleNamespace(
                fuse=fuse, fs_class=fs_class, set_fuse_log_level=set_fuse_log_level
            )

    def test_mount_uses_short_kernel_metadata_ttls(self):
        attr_timeout = YouTubeMusicFS.FUSE_ATTR_TIMEOUT
        entry_timeout = YouTubeMusicFS.FUSE_ENTRY_TIMEOUT
        negative_timeout = YouTubeMusicFS.FUSE_NEGATIVE_TIMEOUT
        with self.patched_mount() as mount:
            mount_ytmusicfs(
                "/tmp/ytmusic", cache_dir="/tmp/cache", browser="brave", foreground=True
            )

        mount.fs_class.assert_called_once_with(cache_dir="/tmp/cache", browser="brave")
        mount.fuse.assert_called_once_with(
            mount.fs_class.return_value,
            "/tmp/ytmusic",
            raw_fi=True,
            foreground=True,
            nothreads=False,
            fsname="ytmusicfs",
            uid=1234,
            gid=2345,
            attr_timeout=attr_timeout,
            entry_timeout=entry_timeout,
            negative_timeout=negative_timeout,
        )
        mount.set_fuse_log_level.assert_called_once_with(logging.WARNING)

    def test_mount_defaults_to_background_and_the_default_cache_directory(self):
        with self.patched_mount() as mount:
            mount_ytmusicfs("/tmp/ytmusic", browser="brave")

        mount.fs_class.assert_called_once_with(cache_dir=None, browser="brave")
        mount.fuse.assert_called_once()
        self.assertIs(mount.fuse.call_args.kwargs["foreground"], False)


class TestYouTubeMusicFSUnlistedPaths(YouTubeMusicFSTestCase):
    """Lookups of paths whose folder has not been listed since mounting."""

    PATH = "/playlists/Mix/Artist - Song.m4a"

    def test_resolve_video_id_lists_unlisted_folder_then_retries(self):
        self.mock_metadata.get_video_id.side_effect = [
            OSError(errno.ENOENT, "missing"),
            "vid123",
        ]

        with patch.object(self.fs, "readdir") as readdir:
            self.assertEqual(self.fs._resolve_video_id(self.PATH), "vid123")

        readdir.assert_called_once_with("/playlists/Mix")
        self.assertEqual(
            self.mock_metadata.get_video_id.call_args_list, [call(self.PATH)] * 2
        )

    def test_open_uses_the_video_id_published_during_the_first_parent_listing(self):
        parent = "/playlists/Mix"
        self.mock_router.validate_path.return_value = True
        self.mock_metadata.get_video_id.side_effect = OSError(errno.ENOENT, "missing")
        self.mock_file_handler.open.return_value = 9

        def list_parent(path):
            self.assertEqual(path, parent)
            self.fs._update_hot_metadata(
                parent, {"Artist - Song.m4a": {"videoId": "newly-listed"}}
            )
            return [".", "..", "Artist - Song.m4a"]

        with patch.object(self.fs, "readdir", side_effect=list_parent) as readdir:
            self.assertEqual(self.fs.open(self.PATH, os.O_RDONLY), 9)

        readdir.assert_called_once_with(parent)
        self.mock_metadata.get_video_id.assert_called_once_with(self.PATH)
        self.mock_file_handler.open.assert_called_once_with(self.PATH, "newly-listed")

    def test_resolve_video_id_raises_when_folder_was_already_listed(self):
        self.mock_cache.get_directory_listing_with_attrs.return_value = {}
        self.mock_metadata.get_video_id.side_effect = OSError(errno.ENOENT, "")

        with (
            patch.object(self.fs, "readdir") as readdir,
            self.assertRaises(OSError),
        ):
            self.fs._resolve_video_id(self.PATH)

        readdir.assert_not_called()
        self.mock_cache.get_directory_listing_with_attrs.assert_called_with(
            "/playlists/Mix"
        )
        self.mock_metadata.get_video_id.assert_called_once_with(self.PATH)

    def test_resolve_video_id_raises_when_folder_cannot_be_listed(self):
        self.mock_metadata.get_video_id.side_effect = OSError(errno.ENOENT, "")

        with (
            patch.object(self.fs, "readdir", side_effect=FuseOSError(errno.ENOENT)),
            self.assertRaises(OSError),
        ):
            self.fs._resolve_video_id(self.PATH)
        self.mock_metadata.get_video_id.assert_called_once_with(self.PATH)

    def test_getattr_unknown_playlist_lists_playlists_before_rejecting(self):
        self.mock_router.validate_path.return_value = False

        with (
            patch.object(self.fs, "readdir") as readdir,
            self.assertRaises(FuseOSError) as context,
        ):
            self.fs.getattr("/playlists/Missing")

        readdir.assert_called_once_with("/playlists")
        self.assertEqual(context.exception.errno, errno.ENOENT)


class TestYouTubeMusicFSOpen(YouTubeMusicFSTestCase):
    """open, read and release, including fusepy's raw_fi file-info mode."""

    def test_open_passes_resolved_video_id_to_file_handler(self):
        file_path = "/playlists/my_playlist/song.m4a"
        self.mock_metadata.get_video_id.return_value = "dQw4w9WgXcQ"
        self.mock_router.validate_path.return_value = True
        self.mock_file_handler.open.return_value = 42

        file_handle = self.fs.open(file_path, os.O_RDONLY)

        self.assertEqual(file_handle, 42)
        self.mock_file_handler.open.assert_called_once_with(file_path, "dQw4w9WgXcQ")
        self.mock_cache.mark_valid.assert_any_call(file_path, is_directory=False)
        self.mock_cache.get_entry_type.assert_called_once_with(file_path)
        self.mock_router.validate_path.assert_called_once_with(file_path)
        self.mock_metadata.get_video_id.assert_called_once_with(file_path)

    def test_open_uses_hot_video_id_without_validating_path(self):
        path = "/liked_songs/a.m4a"
        self.fs.hot_paths[path] = HotPath(video_id="hot1")
        self.mock_file_handler.open.return_value = 5

        self.assertEqual(self.fs.open(path, os.O_RDONLY), 5)

        self.mock_file_handler.open.assert_called_once_with(path, "hot1")
        self.mock_router.validate_path.assert_not_called()
        self.assertEqual(self.fs.stats["open"], 1)
        self.assertEqual(self.fs.stats["video_id_hot_hits"], 1)

    def test_open_rejects_unavailable_hot_video_id(self):
        path = "/liked_songs/a.m4a"
        self.fs.hot_paths[path] = HotPath(video_id="hot1")
        self.mock_cache.is_track_unavailable.return_value = True

        with self.assertRaises(FuseOSError) as cm:
            self.fs.open(path, os.O_RDONLY)

        self.assertEqual(cm.exception.errno, errno.ENOENT)
        self.assertIsNone(cm.exception.__cause__)
        self.mock_file_handler.open.assert_not_called()
        self.mock_cache.is_track_unavailable.assert_called_once_with("hot1")

    def test_open_rejects_unavailable_path_before_stale_valid_cache(self):
        file_path = "/liked_songs/song.m4a"
        self.mock_cache.is_path_unavailable.return_value = True

        with self.assertRaises(FuseOSError) as cm:
            self.fs.open(file_path, os.O_RDONLY)

        self.assertEqual(cm.exception.errno, errno.ENOENT)
        self.assertIsNone(cm.exception.__cause__)
        self.mock_cache.is_path_unavailable.assert_called_once_with(file_path)
        self.mock_router.validate_path.assert_not_called()
        self.mock_file_handler.open.assert_not_called()

    def test_open_directory_raises_eisdir(self):
        self.mock_cache.get_entry_type.return_value = "directory"

        with self.assertRaises(FuseOSError) as cm:
            self.fs.open("/playlists/Mix", os.O_RDONLY)

        self.assertEqual(cm.exception.errno, errno.EISDIR)

    def test_open_unknown_path_raises_enoent(self):
        self.mock_router.validate_path.return_value = False

        with self.assertRaises(FuseOSError) as cm:
            self.fs.open("/liked_songs/missing.m4a", os.O_RDONLY)

        self.assertEqual(cm.exception.errno, errno.ENOENT)
        self.assertIsNone(cm.exception.__cause__)
        self.mock_file_handler.open.assert_not_called()

    def test_open_without_resolvable_video_id_raises_enoent(self):
        self.mock_cache.get_entry_type.return_value = "file"
        for lookup in (
            {"side_effect": OSError(errno.ENOENT, "missing")},
            {"return_value": ""},
        ):
            with self.subTest(lookup=lookup):
                self.mock_metadata.get_video_id.configure_mock(
                    **{"side_effect": None, **lookup}
                )
                with self.assertRaises(FuseOSError) as cm:
                    self.fs.open("/liked_songs/a.m4a", os.O_RDONLY)
                self.assertEqual(cm.exception.errno, errno.ENOENT)
                self.assertIs(cm.exception.__cause__, lookup.get("side_effect"))
        self.mock_file_handler.open.assert_not_called()

    def test_open_unexpected_error_raises_enoent(self):
        self.mock_cache.get_entry_type.return_value = "file"
        self.mock_file_handler.open.side_effect = RuntimeError("boom")

        with self.assertRaises(FuseOSError) as cm:
            self.fs.open("/liked_songs/a.m4a", os.O_RDONLY)

        self.assertEqual(cm.exception.errno, errno.ENOENT)

    def test_open_raw_file_info_with_unknown_size_uses_direct_io(self):
        path = "/liked_songs/a.m4a"
        self.fs.hot_paths[path] = HotPath(video_id="v1")
        self.mock_file_handler.open.return_value = 7
        self.mock_file_handler.read.return_value = b"data"
        self.mock_file_handler.release.return_value = 0
        info = SimpleNamespace(flags=os.O_NONBLOCK, fh=0, direct_io=0)

        with self.assertLogs("test", level="DEBUG") as logs:
            self.assertEqual(self.fs.open(path, info), 0)
        self.assertIn(
            f"open: {path} (flags={os.O_NONBLOCK})",
            [record.getMessage() for record in logs.records],
        )

        self.assertEqual(info.fh, 7)
        self.assertEqual(info.direct_io, 1)
        self.assertEqual(self.fs.read(path, 4, 0, info), b"data")
        self.mock_file_handler.read.assert_called_once_with(path, 4, 0, 7)
        self.fs.release(path, info)
        self.mock_file_handler.release.assert_called_once_with(path, 7)

    def test_open_raw_file_info_with_known_size_keeps_page_cache(self):
        path = "/liked_songs/a.m4a"
        self.fs.hot_paths[path] = HotPath(video_id="v1")
        self.mock_cache.get.side_effect = lambda key: (
            1234 if key == f"filesize:{path}" else None
        )
        info = SimpleNamespace(flags=0, fh=0, direct_io=0)

        self.fs.open(path, info)

        self.assertEqual(info.direct_io, 0)

    def test_open_raw_file_info_for_status_file_uses_direct_io(self):
        info = SimpleNamespace(flags=0, fh=9, direct_io=0)

        self.assertEqual(self.fs.open(YouTubeMusicFS.STATUS_FILE, info), 0)

        self.assertEqual(info.fh, 0)
        self.assertEqual(info.direct_io, 1)

    def test_open_plain_flags_return_handle(self):
        self.fs.hot_paths["/liked_songs/a.m4a"] = HotPath(video_id="v1")
        self.mock_file_handler.open.return_value = 7

        self.assertEqual(self.fs.open("/liked_songs/a.m4a", 0), 7)

    def test_read_delegates_to_file_handler(self):
        file_path = "/playlists/my_playlist/song.m4a"
        mock_data = b"test data" * 100
        self.mock_file_handler.read.return_value = mock_data

        data = self.fs.read(file_path, 1024, 0, 42)

        self.assertEqual(data, mock_data)
        self.mock_file_handler.read.assert_called_once_with(file_path, 1024, 0, 42)
        self.assertEqual(self.fs.stats["read"], 1)

    def test_read_preserves_os_error_code(self):
        self.mock_file_handler.read.side_effect = OSError(errno.ENOENT, "missing")

        with self.assertRaises(FuseOSError) as context:
            self.fs.read("/playlists/my_playlist/song.m4a", 1024, 0, 42)

        self.assertEqual(context.exception.args[0], errno.ENOENT)

    def test_read_os_error_without_errno_becomes_eio(self):
        self.mock_file_handler.read.side_effect = OSError("no code")

        with self.assertRaises(FuseOSError) as cm:
            self.fs.read("/liked_songs/a.m4a", 1024, 0, 42)

        self.assertEqual(cm.exception.errno, errno.EIO)

    def test_read_passes_fuse_errors_through(self):
        self.mock_file_handler.read.side_effect = FuseOSError(errno.EACCES)

        with self.assertRaises(FuseOSError) as cm:
            self.fs.read("/liked_songs/a.m4a", 1024, 0, 42)

        self.assertEqual(cm.exception.errno, errno.EACCES)

    def test_read_unexpected_error_becomes_eio(self):
        self.mock_file_handler.read.side_effect = ValueError("bad")

        with self.assertRaises(FuseOSError) as cm:
            self.fs.read("/liked_songs/a.m4a", 1024, 0, 42)

        self.assertEqual(cm.exception.errno, errno.EIO)

    def test_read_failure_logs_once_per_cooldown(self):
        path = "/playlists/my_playlist/song.m4a"
        error = OSError(errno.ENOENT, "missing")
        self.mock_file_handler.read.side_effect = error
        self.fs.logger = Mock()

        for now in (60, 119.99, 120):
            with (
                patch("ytmusicfs.filesystem.time.time", return_value=now),
                self.assertRaises(FuseOSError) as failed,
            ):
                self.fs.read(path, 1024, 0, 42)
            self.assertIs(failed.exception.__cause__, error)

        self.assertEqual(
            self.fs.logger.warning.call_args_list,
            [call(f"Read failed for {path}: {error}")] * 2,
        )

    def test_release_delegates_to_file_handler(self):
        file_path = "/playlists/my_playlist/song.m4a"
        self.mock_file_handler.release.return_value = 0

        self.assertEqual(self.fs.release(file_path, 42), 0)
        self.mock_file_handler.release.assert_called_once_with(file_path, 42)

    def test_release_error_still_reports_success(self):
        self.mock_file_handler.release.side_effect = RuntimeError("boom")

        self.assertEqual(self.fs.release("/liked_songs/a.m4a", 42), 0)


class TestYouTubeMusicFSRecentResults(YouTubeMusicFSTestCase):
    """Short-lived memo of readdir/getattr results used to absorb FUSE bursts."""

    def test_recent_results_are_bounded(self):
        for index in range(self.fs.RECENT_RESULT_CACHE_SIZE + 100):
            self.fs._store_readdir_result(f"readdir:/p{index}", [".", ".."])

        self.assertEqual(
            len(self.fs.last_access_results), self.fs.RECENT_RESULT_CACHE_SIZE
        )

    def test_readdir_reuses_routed_result_within_cooldown(self):
        self.mock_router.validate_path.return_value = True
        self.mock_router.route.return_value = [".", "..", "a.m4a"]

        first = self.fs.readdir("/playlists/Mix", None)
        second = self.fs.readdir("/playlists/Mix", None)

        self.assertEqual(first, second)
        self.mock_router.route.assert_called_once_with("/playlists/Mix")

    def test_readdir_caches_an_empty_result_without_reusing_it_for_another_path(self):
        file = "/liked_songs/Track.m4a"
        directory = "/playlists/Mix"
        self.mock_cache.get_entry_type.side_effect = {file: "file"}.get
        self.mock_router.validate_path.return_value = True
        self.mock_router.route.return_value = [".", "..", "item.m4a"]
        with patch("ytmusicfs.filesystem.time.time", return_value=100):
            self.assertEqual(self.fs.readdir(file), [".", ".."])
            self.assertEqual(self.fs.readdir(file), [".", ".."])
            self.assertEqual(self.fs.readdir(directory), [".", "..", "item.m4a"])

        self.assertEqual(
            self.mock_cache.get_entry_type.call_args_list, [call(file), call(directory)]
        )

    def test_readdir_does_not_reuse_a_result_without_its_access_time(self):
        directory = "/playlists/Mix"
        self.fs.last_access_results[f"readdir:{directory}"] = [".", "..", "old.m4a"]
        self.mock_router.validate_path.return_value = True
        self.mock_router.route.return_value = [".", "..", "new.m4a"]
        with patch("ytmusicfs.filesystem.time.time", return_value=1):
            self.assertEqual(self.fs.readdir(directory), [".", "..", "new.m4a"])

    def test_readdir_routes_again_after_cooldown(self):
        self.mock_router.validate_path.return_value = True
        self.mock_router.route.side_effect = [
            [".", "..", "old.m4a"],
            [".", "..", "new.m4a"],
        ]
        directory = "/playlists/Mix"

        with patch("ytmusicfs.filesystem.time.time", return_value=100):
            self.assertIn("old.m4a", self.fs.readdir(directory))
        with patch("ytmusicfs.filesystem.time.time", return_value=100.75):
            self.assertIn("old.m4a", self.fs.readdir(directory))
        with patch("ytmusicfs.filesystem.time.time", return_value=101):
            self.assertIn("new.m4a", self.fs.readdir(directory))

        self.assertEqual(self.mock_router.route.call_count, 2)

    def test_readdir_routes_within_cooldown_when_no_result_was_stored(self):
        # An earlier call that failed starts the cooldown without a result.
        self.fs.last_access_time["readdir:/playlists/Mix"] = time.time()
        self.mock_router.validate_path.return_value = True
        self.mock_router.route.return_value = [".", "..", "a.m4a"]

        result = self.fs.readdir("/playlists/Mix", None)

        self.assertEqual(result, [".", "..", "a.m4a"])
        self.mock_router.route.assert_called_once_with("/playlists/Mix")

    def test_getattr_reuses_result_within_cooldown(self):
        self.mock_cache.get_file_attrs_from_parent_dir.return_value = {
            "st_mode": stat.S_IFREG | 0o444,
            "st_size": 10,
        }

        first = self.fs.getattr("/liked_songs/a.m4a")
        second = self.fs.getattr("/liked_songs/a.m4a")

        self.assertEqual(first, second)
        self.mock_cache.get_file_attrs_from_parent_dir.assert_called_once()


class TestYouTubeMusicFSSizeLookups(unittest.TestCase):
    """Size bookkeeping that runs on every getattr and streamed range."""

    def setUp(self):
        self.temp_dir = tempfile.mkdtemp()
        self.fs = object.__new__(YouTubeMusicFS)
        self.fs.cache = Mock()
        self.fs.cache.cache_dir = self.temp_dir
        self.fs.cache.get.return_value = None
        self.fs.cache.get_file_attrs_from_parent_dir.return_value = None
        self.fs.metadata_manager = Mock()
        self.fs.metadata_manager.get_video_id.side_effect = OSError(errno.ENOENT, "")
        self.fs.hot_metadata_lock = threading.RLock()
        self.fs.last_access_lock = threading.RLock()
        self.fs.hot_paths = {}
        self.fs.last_access_results = {}
        self.fs.complete_audio_sizes = {}
        self.fs.reported_file_sizes = {}

    def tearDown(self):
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def test_update_file_size_persists_each_size_once(self):
        for _ in range(5):
            self.fs._update_file_size("/liked_songs/a.m4a", 1234)
        self.fs._update_file_size("/liked_songs/a.m4a", 5678)

        self.assertEqual(self.fs.cache.set.call_count, 2)
        self.assertEqual(self.fs.cache.update_file_attrs_in_parent_dir.call_count, 2)

    def test_complete_audio_size_is_memoized_until_status_changes(self):
        audio_dir = Path(self.temp_dir) / "audio"
        audio_dir.mkdir()
        (audio_dir / "vid.m4a").write_bytes(b"x" * 10)
        status = audio_dir / "vid.status"
        status.write_text("downloading:141")
        os.utime(status, ns=(1, 1))
        self.assertIsNone(self.fs._complete_cached_audio_size("vid"))

        status.write_text("complete:141")
        os.utime(status, ns=(2, 2))
        with patch.object(Path, "read_text", wraps=status.read_text) as read_text:
            self.assertEqual(self.fs._complete_cached_audio_size("vid"), 10)
            self.assertEqual(self.fs._complete_cached_audio_size("vid"), 10)
        self.assertEqual(read_text.call_count, 1)
        self.assertIsNone(self.fs._complete_cached_audio_size("missing"))

    def test_complete_audio_size_is_none_when_audio_file_is_missing(self):
        audio_dir = Path(self.temp_dir) / "audio"
        audio_dir.mkdir()
        (audio_dir / "vid.status").write_text("complete:141")

        self.assertIsNone(self.fs._complete_cached_audio_size("vid"))

    def test_real_file_size_falls_back_to_metadata_video_id(self):
        audio_dir = Path(self.temp_dir) / "audio"
        audio_dir.mkdir()
        (audio_dir / "meta.m4a").write_bytes(b"x" * 3)
        (audio_dir / "meta.status").write_text("complete:141")
        self.fs.metadata_manager.get_video_id.side_effect = None
        self.fs.metadata_manager.get_video_id.return_value = "meta"

        self.assertEqual(self.fs._get_real_file_size("/liked_songs/a.m4a"), 3)
        self.fs.metadata_manager.get_video_id.assert_called_once_with(
            "/liked_songs/a.m4a"
        )

    def test_real_file_size_uses_persisted_size_or_none(self):
        self.assertIsNone(self.fs._get_real_file_size("/liked_songs/a.m4a"))

        self.fs.cache.get.return_value = 99
        self.assertEqual(self.fs._get_real_file_size("/liked_songs/a.m4a"), 99)
        self.fs.cache.get.assert_called_with("filesize:/liked_songs/a.m4a")

    def test_advertised_size_prefers_real_size_then_listing_size(self):
        path = "/liked_songs/a.m4a"
        self.assertIsNone(self.fs._get_advertised_file_size(path))

        self.fs.cache.get_file_attrs_from_parent_dir.return_value = {"st_mode": 1}
        self.assertIsNone(self.fs._get_advertised_file_size(path))

        self.fs.cache.get_file_attrs_from_parent_dir.return_value = {"st_size": 50}
        self.assertEqual(self.fs._get_advertised_file_size(path), 50)

        self.fs.cache.get.return_value = 60
        self.assertEqual(self.fs._get_advertised_file_size(path), 60)
        self.fs.cache.get_file_attrs_from_parent_dir.assert_called_with(path)
        self.fs.cache.get.assert_called_with(f"filesize:{path}")

    def test_update_file_size_without_hot_entry_only_persists(self):
        self.fs._update_file_size("/liked_songs/cold.m4a", 10)

        self.assertEqual(self.fs.hot_paths, {})
        self.fs.cache.set.assert_called_once_with("filesize:/liked_songs/cold.m4a", 10)


class TestYouTubeMusicFSPrecache(YouTubeMusicFSTestCase):
    """Idle pre-caching of the first tracks of each listed directory."""

    def publish_tracks(self, dir_path, count, prefix="song"):
        names = [f"{prefix}{index}.m4a" for index in range(count)]
        for index, name in enumerate(names):
            self.fs.hot_paths[f"{dir_path}/{name}"] = HotPath(
                video_id=f"{prefix}-v{index}"
            )
        return names

    def test_readdir_schedules_idle_precache_for_audio_entries(self):
        playlist_path = "/playlists/my_playlist"
        self.fs.hot_paths[f"{playlist_path}/song1.m4a"] = HotPath(video_id="video1")
        self.fs.hot_paths[f"{playlist_path}/song2.m4a"] = HotPath(video_id="video2")
        self.mock_router.validate_path.return_value = True
        self.mock_router.route.return_value = [".", "..", "song1.m4a", "song2.m4a"]

        self.fs.readdir(playlist_path, None)

        self.assertEqual(
            list(self.fs.precache_queue),
            [
                (f"{playlist_path}/song1.m4a", "video1"),
                (f"{playlist_path}/song2.m4a", "video2"),
            ],
        )
        self.mock_thread_manager.submit_task.assert_any_call(
            "io", self.fs._run_precache_worker
        )
        self.assertEqual(
            self.fs.precache_queued_paths,
            {f"{playlist_path}/song1.m4a", f"{playlist_path}/song2.m4a"},
        )
        self.assertIs(self.fs.precache_worker_running, True)
        self.assertEqual(self.fs.stats["precache_queued"], 2)

    def test_precache_keeps_queueing_after_an_already_queued_entry(self):
        directory = "/liked_songs"
        names = self.publish_tracks(directory, 2)
        first = (f"{directory}/{names[0]}", "song-v0")
        second = (f"{directory}/{names[1]}", "song-v1")
        self.fs.precache_queue.append(first)
        self.fs.precache_queued_paths.add(first[0])
        self.fs.precache_worker_running = True
        self.mock_thread_manager.submit_task.reset_mock()

        self.fs._schedule_precache_for_entries(directory, names)

        self.assertEqual(list(self.fs.precache_queue), [first, second])
        self.assertEqual(self.fs.precache_queued_paths, {first[0], second[0]})
        self.mock_thread_manager.submit_task.assert_not_called()

    def test_precache_queues_at_most_tracks_per_directory(self):
        names = self.publish_tracks("/liked_songs", 12)

        self.fs._schedule_precache_for_entries("/liked_songs", names)

        self.assertEqual(
            len(self.fs.precache_queue), self.fs.PRECACHE_TRACKS_PER_DIRECTORY
        )

    def test_precache_skips_non_audio_unknown_unavailable_and_queued_entries(self):
        dir_path = "/liked_songs"
        names = self.publish_tracks(dir_path, 3)
        self.mock_cache.get_unavailable_video_ids.return_value = {"song-v1"}
        self.fs.hot_paths[f"{dir_path}/cover.jpg"] = HotPath(video_id="cover")
        self.fs.precache_queued_paths.add(f"{dir_path}/song2.m4a")
        self.fs.precache_worker_running = True

        self.fs._schedule_precache_for_entries(
            dir_path, [".", "..", "cover.jpg", "unknown.m4a", *names]
        )

        self.assertEqual(
            list(self.fs.precache_queue), [(f"{dir_path}/song0.m4a", "song-v0")]
        )
        self.mock_thread_manager.submit_task.assert_not_called()

    def test_precache_without_candidates_does_not_start_worker(self):
        self.fs._schedule_precache_for_entries("/liked_songs", [".", "..", "x.m4a"])

        self.assertEqual(len(self.fs.precache_queue), 0)
        self.mock_thread_manager.submit_task.assert_not_called()

    def test_precache_respects_max_queue_depth(self):
        self.fs.precache_queue.extend(
            ("/old", "v") for _ in range(self.fs.PRECACHE_MAX_QUEUE_DEPTH)
        )
        self.fs.precache_worker_running = True
        names = self.publish_tracks("/liked_songs", 2)

        self.fs._schedule_precache_for_entries("/liked_songs", names)

        self.assertEqual(len(self.fs.precache_queue), self.fs.PRECACHE_MAX_QUEUE_DEPTH)
        self.assertEqual(self.fs.precache_queued_paths, set())

    def test_precache_worker_records_each_outcome_and_stops_when_empty(self):
        self.fs.last_fs_activity = 0
        self.fs.precache_worker_running = True
        self.fs.precache_queue.extend(
            [("/a", "dead"), ("/b", "ok"), ("/c", "cached"), ("/d", "err")]
        )
        self.mock_cache.is_track_unavailable.side_effect = lambda vid: vid == "dead"
        outcomes = {"ok": True, "cached": False}

        def precache(_path, video_id):
            if video_id == "err":
                raise RuntimeError("network")
            return outcomes[video_id]

        self.mock_file_handler.precache.side_effect = precache

        self.fs._run_precache_worker()

        self.assertEqual(self.fs.stats["precache_started"], 3)
        self.assertEqual(self.fs.stats["precache_completed"], 1)
        self.assertEqual(self.fs.stats["precache_skipped"], 2)
        self.assertEqual(self.fs.stats["precache_failed"], 1)
        self.assertFalse(self.fs.precache_worker_running)
        self.mock_thread_manager.submit_task.assert_not_called()

    def test_precache_worker_does_not_count_its_own_stats_as_activity(self):
        self.fs.last_fs_activity = 0
        self.fs.precache_queue.extend([("/a", "v1"), ("/b", "v2")])
        self.mock_file_handler.precache.return_value = True

        with patch("ytmusicfs.filesystem.time.sleep") as sleep:
            self.fs._run_precache_worker()

        sleep.assert_not_called()
        self.assertEqual(self.fs.last_fs_activity, 0)
        self.assertEqual(self.fs.stats["precache_completed"], 2)

    def test_precache_worker_waits_for_filesystem_to_go_idle(self):
        self.fs.last_fs_activity = time.time()
        self.fs.precache_queue.append(("/a", "v"))
        self.mock_file_handler.precache.return_value = True

        def idle(_seconds):
            self.fs.last_fs_activity = 0

        with patch("ytmusicfs.filesystem.time.sleep", side_effect=idle) as sleep:
            self.fs._run_precache_worker()

        sleep.assert_called_once_with(0.25)
        self.assertEqual(self.fs.stats["precache_completed"], 1)

    def test_precache_starts_exactly_at_idle_threshold_and_releases_the_path(self):
        path = "/liked_songs/Track.m4a"
        self.fs.last_fs_activity = 100
        self.fs.precache_worker_running = True
        self.fs.precache_queue.append((path, "vid"))
        self.fs.precache_queued_paths.add(path)
        self.mock_file_handler.precache.return_value = True
        with (
            patch(
                "ytmusicfs.filesystem.time.time",
                return_value=100 + self.fs.PRECACHE_IDLE_SECONDS,
            ),
            patch(
                "ytmusicfs.filesystem.time.sleep",
                side_effect=AssertionError("worker must not wait at the threshold"),
            ),
        ):
            self.fs._run_precache_worker()

        self.mock_file_handler.precache.assert_called_once_with(path, "vid")
        self.assertEqual(self.fs.precache_queued_paths, set())
        self.assertIs(self.fs.precache_worker_running, False)

    def test_precache_worker_drops_queue_on_shutdown(self):
        self.fs.last_fs_activity = time.time()
        self.fs.precache_worker_running = True
        self.fs.precache_queue.extend([("/a", "v1"), ("/b", "v2")])
        self.fs.precache_queued_paths.update({"/a", "/b"})
        self.mock_thread_manager.is_shutdown.return_value = True

        with patch("ytmusicfs.filesystem.time.sleep") as sleep:
            self.fs._run_precache_worker()

        sleep.assert_not_called()
        self.mock_file_handler.precache.assert_not_called()
        self.assertEqual(len(self.fs.precache_queue), 0)
        self.assertEqual(self.fs.precache_queued_paths, set())
        self.assertFalse(self.fs.precache_worker_running)
        self.mock_thread_manager.submit_task.assert_not_called()

    def test_precache_worker_resubmits_itself_when_interrupted_with_work_left(self):
        self.fs.last_fs_activity = 0
        self.fs.precache_queue.extend([("/a", "v1"), ("/b", "v2")])
        self.mock_cache.is_track_unavailable.side_effect = RuntimeError("db closed")

        with self.assertRaises(RuntimeError):
            self.fs._run_precache_worker()

        self.mock_thread_manager.submit_task.assert_called_once_with(
            "io", self.fs._run_precache_worker
        )

    def test_idle_worker_handoff_does_not_schedule_two_workers(self):
        directory = "/liked_songs"
        names = self.publish_tracks(directory, 1)
        self.fs.last_fs_activity = 0
        self.fs.precache_worker_running = True
        self.mock_thread_manager.submit_task.reset_mock()
        lock = self.fs.precache_lock
        handed_off = False

        class HandoffAfterUnlock:
            def __enter__(self):
                return lock.__enter__()

            def __exit__(self, *details):
                nonlocal handed_off
                lock.__exit__(*details)
                if not handed_off:
                    handed_off = True
                    enqueue()

        def enqueue():
            self.fs._schedule_precache_for_entries(directory, names)

        self.fs.precache_lock = HandoffAfterUnlock()
        self.fs._run_precache_worker()

        self.mock_thread_manager.submit_task.assert_called_once_with(
            "io", self.fs._run_precache_worker
        )


class TestYouTubeMusicFSBackgroundWork(YouTubeMusicFSTestCase):
    """Post-mount refresh, playlist prefetch, trigger polling and auto-repair."""

    def run_tasks_inline(self):
        def submit_task(_pool, fn, *args):
            future = Future()
            future.set_result(fn(*args))
            return future

        self.mock_thread_manager.submit_task.side_effect = submit_task

    def refresh_state(self):
        with self.fs.refresh_state_lock:
            return dict(self.fs.refresh_state)

    def test_mount_init_refreshes_roots_only_for_saved_registry(self):
        for loaded_from_cache, expected_calls in ((True, 1), (False, 0)):
            fs = object.__new__(YouTubeMusicFS)
            fs.fetcher = Mock(registry_loaded_from_cache=loaded_from_cache)
            fs.logger = logging.getLogger("test")
            fs._check_repair_notifications = Mock()
            fs._automatic_refresh_after_mount = Mock()
            fs._poll_repair_notifications = Mock()
            done = threading.Event()
            fs.fetcher.refresh_library_roots.side_effect = lambda _d=done: _d.set()

            fs.init("/")

            if expected_calls:
                self.assertTrue(done.wait(2))
            self.assertEqual(
                fs.fetcher.refresh_library_roots.call_count, expected_calls
            )

    def test_mount_init_starts_all_workers_as_daemons_after_processing_repairs(self):
        self.mock_fetcher.registry_loaded_from_cache = True
        events = []
        delayed_targets = {
            self.fs._refresh_library_roots: "roots",
            self.fs._automatic_refresh_after_mount: "library",
            self.fs._poll_repair_notifications: "repair poll",
        }

        def new_worker(*, target, daemon):
            self.assertIs(daemon, True)
            return Mock(start=lambda: events.append(delayed_targets[target]))

        with (
            patch("ytmusicfs.filesystem.threading.Thread", side_effect=new_worker),
            patch.object(
                self.fs,
                "_check_repair_notifications",
                side_effect=lambda: events.append("pending repairs"),
            ),
        ):
            self.fs.init("/")

        self.assertEqual(events, ["pending repairs", "roots", "library", "repair poll"])

    def test_refresh_library_roots_logs_failures(self):
        self.mock_fetcher.refresh_library_roots.side_effect = RuntimeError("offline")
        self.fs.logger = Mock()

        self.fs._refresh_library_roots()

        self.fs.logger.warning.assert_called_once()

    def test_automatic_refresh_prefetches_after_liked_songs(self):
        self.fs.last_fs_activity = 92.75
        self.fs.refresh_state["running"] = True

        def wait_for_quiet(seconds):
            self.assertEqual(seconds, 15)
            self.assertEqual(self.refresh_state()["phase"], "scheduled")
            self.assertEqual(
                self.refresh_state()["last_result"], "waiting for idle filesystem"
            )
            self.assertIs(self.refresh_state()["running"], False)
            return True

        def begin_prefetch():
            self.assertEqual(self.refresh_state()["phase"], "liked_songs")
            self.assertIs(self.refresh_state()["running"], True)
            self.assertIsNone(self.refresh_state()["last_result"])
            return True

        with (
            patch("ytmusicfs.filesystem.time.time", return_value=100.75),
            patch.object(self.fs, "_sleep_refresh_delay", side_effect=wait_for_quiet),
            patch.object(
                self.fs, "_prefetch_playlist_album_contents", side_effect=begin_prefetch
            ) as mock_prefetch,
        ):
            self.fs._automatic_refresh_after_mount()

        self.mock_fetcher.refresh_liked_songs_automatic.assert_called_once_with()
        mock_prefetch.assert_called_once_with()
        state = self.refresh_state()
        self.assertEqual(state["last_result"], "ok")
        self.assertEqual(state["phase"], "idle")
        self.assertEqual(state["last_started"], 100)
        self.assertEqual(state["last_finished"], 100)
        self.assertEqual(state["backoffs"], 0)
        self.assertIs(state["running"], False)

    def test_automatic_refresh_stops_when_cancelled_before_start(self):
        with patch.object(self.fs, "_sleep_refresh_delay", return_value=False):
            self.fs._automatic_refresh_after_mount()

        self.mock_fetcher.refresh_liked_songs_automatic.assert_not_called()
        self.assertEqual(self.refresh_state()["phase"], "scheduled")

    def test_automatic_refresh_does_not_report_success_after_prefetch_is_cancelled(
        self,
    ):
        self.fs.last_fs_activity = 0
        self.mock_fetcher.PLAYLIST_REGISTRY = [
            {"type": "album", "id": "MPREb_one", "path": "/albums/One", "name": "One"}
        ]

        def stop_after_liked_songs():
            self.mock_thread_manager.is_shutdown.return_value = True

        self.mock_fetcher.refresh_liked_songs_automatic.side_effect = (
            stop_after_liked_songs
        )
        with (
            patch("ytmusicfs.filesystem.time.time", return_value=100),
            patch.object(self.fs, "_sleep_refresh_delay", return_value=True),
        ):
            self.fs._automatic_refresh_after_mount()

        state = self.refresh_state()
        self.assertEqual(state["last_result"], "cancelled during shutdown")
        self.assertEqual(state["phase"], "idle")
        self.assertEqual(state["last_started"], 100)
        self.assertEqual(state["last_finished"], 100)
        self.assertIs(state["running"], False)
        self.mock_fetcher.fetch_playlist_content.assert_not_called()

    def test_automatic_refresh_succeeds_without_albums_or_playlists(self):
        self.fs.last_fs_activity = 0
        self.mock_fetcher.PLAYLIST_REGISTRY = [{"type": "liked_songs"}]
        with patch.object(self.fs, "_sleep_refresh_delay", side_effect=[True]):
            self.fs._automatic_refresh_after_mount()

        self.assertEqual(self.refresh_state()["last_result"], "ok")
        self.mock_fetcher.fetch_playlist_content.assert_not_called()

    def test_automatic_refresh_propagates_cancellation_while_waiting_for_idle(self):
        self.fs.last_fs_activity = 0
        self.mock_fetcher.PLAYLIST_REGISTRY = [
            {"type": "album", "id": "MPREb_one", "path": "/albums/One", "name": "One"}
        ]

        def late_activity():
            self.fs.last_fs_activity = 100

        self.mock_fetcher.refresh_liked_songs_automatic.side_effect = late_activity
        with (
            patch("ytmusicfs.filesystem.time.time", return_value=100),
            patch.object(
                self.fs, "_sleep_refresh_delay", side_effect=[True, False]
            ) as delay,
        ):
            self.fs._automatic_refresh_after_mount()

        self.assertEqual(delay.call_args_list, [call(15), call(5)])
        self.assertEqual(
            self.refresh_state()["last_result"], "cancelled during shutdown"
        )
        self.mock_fetcher.fetch_playlist_content.assert_not_called()

    def test_automatic_refresh_backs_off_while_active_then_can_be_cancelled(self):
        self.fs.last_fs_activity = time.time() + 60

        with patch.object(
            self.fs, "_sleep_refresh_delay", side_effect=[True, True, False]
        ) as delay:
            self.fs._automatic_refresh_after_mount()

        self.assertEqual(delay.call_args_list, [call(15), call(5), call(5)])
        self.assertEqual(self.refresh_state()["backoffs"], 2)
        self.mock_fetcher.refresh_liked_songs_automatic.assert_not_called()

    def test_refresh_backoff_restarts_missing_or_invalid_counters(self):
        for previous in ({}, {"backoffs": "bad"}, {"backoffs": 8}):
            with self.subTest(previous=previous):
                self.fs.refresh_state = previous.copy()
                self.fs._record_refresh_backoff()

                expected = 9 if previous.get("backoffs") == 8 else 1
                self.assertEqual(
                    self.refresh_state(),
                    {
                        "backoffs": expected,
                        "last_result": "backing off for filesystem activity",
                    },
                )

    def test_wait_for_playlist_prefetch_stops_waiting_at_the_idle_boundary(self):
        self.fs.last_fs_activity = 100
        with (
            patch(
                "ytmusicfs.filesystem.time.time",
                side_effect=[107, 108],
            ),
            patch.object(self.fs, "_sleep_refresh_delay", return_value=True) as sleep,
        ):
            self.assertIs(self.fs._wait_for_playlist_prefetch_idle(), True)

        sleep.assert_called_once_with(5)
        self.assertEqual(self.refresh_state()["backoffs"], 1)

    def test_mount_counts_as_activity_before_the_first_fs_request(self):
        now = 100

        def idle(_seconds):
            nonlocal now
            now += 8
            return True

        with patch("ytmusicfs.filesystem.time.time", side_effect=lambda: now):
            self.fs._initialize_runtime_state()
            with patch.object(
                self.fs, "_sleep_refresh_delay", side_effect=idle
            ) as sleep:
                self.assertIs(self.fs._wait_for_playlist_prefetch_idle(), True)
        sleep.assert_called_once_with(5)

    def test_prefetch_counters_handle_missing_or_invalid_state(self):
        for state in (None, {}, {"completed": "invalid"}, {"completed": 4}):
            with self.subTest(state=state):
                self.fs.refresh_state["playlist_prefetch"] = state
                self.fs._increment_playlist_prefetch_state("completed")

                expected = 5 if state == {"completed": 4} else 1
                self.assertEqual(
                    self.refresh_state()["playlist_prefetch"], {"completed": expected}
                )

    def test_automatic_refresh_records_failure_and_skips_prefetch(self):
        self.fs.last_fs_activity = 0
        self.mock_fetcher.refresh_liked_songs_automatic.side_effect = RuntimeError(
            "quota"
        )

        with (
            patch("ytmusicfs.filesystem.time.time", return_value=123.0),
            patch.object(self.fs, "_sleep_refresh_delay", return_value=True),
            patch.object(self.fs, "_prefetch_playlist_album_contents") as prefetch,
        ):
            self.fs._automatic_refresh_after_mount()

        prefetch.assert_not_called()
        state = self.refresh_state()
        self.assertEqual(state["last_result"], "failed: quota")
        self.assertEqual(state["phase"], "idle")
        self.assertIs(state["running"], False)
        self.assertEqual(state["last_finished"], 123)

    def test_sleep_refresh_delay_sleeps_each_second_until_shutdown(self):
        with patch("ytmusicfs.filesystem.time.sleep") as sleep:
            self.assertTrue(self.fs._sleep_refresh_delay(3))
            self.assertEqual(sleep.call_count, 3)

            self.fs.refresh_state.update(running=True, phase="playlist_prefetch")
            self.mock_thread_manager.is_shutdown.side_effect = [False, True]
            self.assertFalse(self.fs._sleep_refresh_delay(3))

        self.assertEqual(sleep.call_args_list, [call(1)] * 4)
        self.assertIs(self.refresh_state()["running"], False)
        self.assertEqual(self.refresh_state()["phase"], "idle")
        self.assertEqual(
            self.refresh_state()["last_result"], "cancelled during shutdown"
        )

    def test_prefetch_status_replaces_previous_run_and_names_each_active_entry(self):
        self.fs.last_fs_activity = 0
        first = "/playlists/one"
        second = "/albums/two"
        self.mock_fetcher.PLAYLIST_REGISTRY = [
            {"type": "playlist", "name": "One", "path": first, "id": "PL_one"},
            {"type": "album", "path": second, "id": "MPREb_two"},
        ]
        self.fs.refresh_state["playlist_prefetch"] = {
            "queued": 12,
            "completed": 9,
            "skipped": 2,
            "failed": 1,
            "current": "old",
        }
        snapshots = []

        def remember_status():
            data = self.fs.read("/.ytmusicfs/status.json", 4096, 0, 0)
            refresh = json.loads(data)["refresh"]
            self.assertEqual(refresh["phase"], "playlist_prefetch")
            snapshots.append(refresh["playlist_prefetch"])
            return True

        self.mock_fetcher.fetch_playlist_content.side_effect = (
            lambda *_args, **_kwargs: remember_status()
        )
        with patch.object(
            self.fs, "_wait_for_playlist_prefetch_idle", side_effect=remember_status
        ):
            self.assertIs(self.fs._prefetch_playlist_album_contents(), True)

        initial = {
            "queued": 2,
            "completed": 0,
            "skipped": 0,
            "failed": 0,
            "current": None,
        }
        self.assertEqual(
            snapshots,
            [
                initial,
                {**initial, "current": "One"},
                {**initial, "completed": 1},
                {**initial, "completed": 1, "current": second},
            ],
        )
        self.assertEqual(
            self.refresh_state()["playlist_prefetch"], {**initial, "completed": 2}
        )

    def test_playlist_prefetch_skips_cached_and_fetches_uncached_entries(self):
        self.fs.last_fs_activity = time.time() - 20
        self.mock_fetcher.PLAYLIST_REGISTRY = [
            {
                "name": "cached",
                "id": "PL_CACHED",
                "type": "playlist",
                "path": "/playlists/cached",
            },
            {
                "name": "uncached",
                "id": "PL_UNCACHED",
                "type": "playlist",
                "path": "/playlists/uncached",
            },
            {
                "name": "album",
                "id": "MPREb_123",
                "type": "album",
                "path": "/albums/album",
            },
            {
                "name": "liked_songs",
                "id": "LM",
                "type": "liked_songs",
                "path": "/liked_songs",
            },
        ]
        self.mock_cache.get.side_effect = lambda key: (
            [{"filename": "song.m4a"}] if key == "/playlists/cached_processed" else []
        )

        self.assertIs(self.fs._prefetch_playlist_album_contents(), True)

        self.mock_fetcher.fetch_playlist_content.assert_any_call(
            "PL_UNCACHED", "/playlists/uncached", force_refresh=False
        )
        self.mock_fetcher.fetch_playlist_content.assert_any_call(
            "MPREb_123", "/albums/album", force_refresh=False
        )
        self.assertEqual(self.mock_fetcher.fetch_playlist_content.call_count, 2)
        prefetch = self.refresh_state()["playlist_prefetch"]
        self.assertEqual(prefetch["queued"], 3)
        self.assertEqual(prefetch["skipped"], 1)
        self.assertEqual(prefetch["completed"], 2)
        self.assertEqual(prefetch["failed"], 0)

    def test_playlist_prefetch_counts_failures_and_continues(self):
        self.fs.last_fs_activity = 0
        self.mock_fetcher.PLAYLIST_REGISTRY = [
            {"name": "a", "id": "PL_A", "type": "playlist", "path": "/playlists/a"},
            {"name": "b", "id": "PL_B", "type": "playlist", "path": "/playlists/b"},
        ]
        self.mock_fetcher.fetch_playlist_content.side_effect = [
            RuntimeError("boom"),
            ["x.m4a"],
        ]

        self.fs._prefetch_playlist_album_contents()

        prefetch = self.refresh_state()["playlist_prefetch"]
        self.assertEqual(prefetch["failed"], 1)
        self.assertEqual(prefetch["completed"], 1)
        self.assertIsNone(prefetch["current"])

    def test_playlist_prefetch_with_no_entries_leaves_phase_unchanged(self):
        self.mock_fetcher.PLAYLIST_REGISTRY = [
            {"name": "liked_songs", "type": "liked_songs", "path": "/liked_songs"}
        ]

        self.fs._prefetch_playlist_album_contents()

        state = self.refresh_state()
        self.assertEqual(state["phase"], "idle")
        self.assertEqual(state["playlist_prefetch"]["queued"], 0)

    def test_playlist_prefetch_stops_on_shutdown(self):
        self.mock_fetcher.PLAYLIST_REGISTRY = [
            {"name": "a", "id": "PL_A", "type": "playlist", "path": "/playlists/a"}
        ]
        self.mock_thread_manager.is_shutdown.return_value = True

        self.fs._prefetch_playlist_album_contents()

        self.mock_fetcher.fetch_playlist_content.assert_not_called()
        self.assertEqual(
            self.refresh_state()["last_result"], "cancelled during shutdown"
        )

    def test_playlist_prefetch_stops_when_idle_wait_is_cancelled(self):
        self.mock_fetcher.PLAYLIST_REGISTRY = [
            {"name": "a", "id": "PL_A", "type": "playlist", "path": "/playlists/a"}
        ]

        with patch.object(
            self.fs, "_wait_for_playlist_prefetch_idle", return_value=False
        ):
            self.fs._prefetch_playlist_album_contents()

        self.mock_fetcher.fetch_playlist_content.assert_not_called()

    def test_playlist_prefetch_backs_off_while_filesystem_is_active(self):
        self.fs.last_fs_activity = time.time()

        with patch.object(self.fs, "_sleep_refresh_delay", return_value=False):
            result = self.fs._wait_for_playlist_prefetch_idle()

        self.assertFalse(result)
        self.assertGreater(self.refresh_state()["backoffs"], 0)

    def test_playlist_prefetch_resumes_once_filesystem_goes_idle(self):
        self.fs.last_fs_activity = time.time()

        def sleep(_seconds):
            self.fs.last_fs_activity = 0
            return True

        with patch.object(self.fs, "_sleep_refresh_delay", side_effect=sleep):
            self.assertTrue(self.fs._wait_for_playlist_prefetch_idle())

        self.assertEqual(self.refresh_state()["backoffs"], 1)

    def test_check_repair_notifications_handles_refresh(self):
        self.mock_cache.get_pending_cache_trigger.return_value = "refresh"
        self.mock_cache.get_pending_repair_trigger.return_value = None
        self.fs.hot_paths["/liked_songs/a.m4a"] = HotPath(video_id="v")

        self.fs._check_repair_notifications()

        self.mock_cache.clear_metadata.assert_called_once()
        self.mock_cache.clear_cache_trigger.assert_called_once_with("refresh")
        self.mock_thread_manager.submit_task.assert_called_once_with(
            "api", self.fs._automatic_refresh_after_mount
        )
        self.assertEqual(self.fs.hot_paths, {})

    def test_check_repair_notifications_handles_clear(self):
        self.mock_cache.get_pending_cache_trigger.return_value = "clear"
        self.mock_cache.get_pending_repair_trigger.return_value = None

        self.fs._check_repair_notifications()

        self.mock_cache.clear_all.assert_called_once()
        self.mock_cache.clear_cache_trigger.assert_called_once_with("clear")
        self.mock_thread_manager.submit_task.assert_called_once()

    def test_check_repair_notifications_prefers_clear_over_refresh(self):
        self.mock_cache.get_pending_cache_trigger.return_value = "clear"

        self.fs._check_repair_notifications()

        self.mock_cache.clear_all.assert_called_once()
        self.mock_cache.clear_metadata.assert_not_called()

    def test_check_repair_notifications_falls_back_to_repair(self):
        path = "/liked_songs/song.m4a"
        repairs = [
            {"old_video_id": "old1", "path": path},
            {"old_video_id": "x"},
            {"path": "/liked_songs/already_invalidated.m4a"},
        ]
        self.mock_cache.get_pending_cache_trigger.return_value = None
        self.mock_cache.get_pending_repair_trigger.return_value = {"repairs": repairs}
        self.fs.hot_paths[path] = HotPath(video_id="old1")
        self.fs.hot_paths["/liked_songs/other.m4a"] = HotPath(video_id="o")

        self.fs._check_repair_notifications()

        self.mock_cache.invalidate_repaired_paths.assert_called_once_with(repairs)
        self.mock_cache.clear_repair_trigger.assert_called_once()
        self.assertEqual(list(self.fs.hot_paths), ["/liked_songs/other.m4a"])

    def test_check_repair_notifications_clears_empty_repair_trigger(self):
        self.mock_cache.get_pending_cache_trigger.return_value = None
        self.mock_cache.get_pending_repair_trigger.return_value = {"repairs": []}

        self.fs._check_repair_notifications()

        self.mock_cache.invalidate_repaired_paths.assert_not_called()
        self.mock_cache.clear_repair_trigger.assert_called_once_with()

    def test_check_repair_notifications_without_triggers_changes_nothing(self):
        self.mock_cache.get_pending_cache_trigger.return_value = None
        self.mock_cache.get_pending_repair_trigger.return_value = None

        self.fs._check_repair_notifications()

        self.mock_cache.clear_repair_trigger.assert_not_called()
        self.mock_thread_manager.submit_task.assert_not_called()

    def test_check_repair_notifications_swallows_trigger_errors(self):
        self.mock_cache.get_pending_cache_trigger.side_effect = OSError("disk")
        self.fs.logger = Mock()

        self.fs._check_repair_notifications()

        self.fs.logger.warning.assert_called_once()

    def test_poll_repair_notifications_checks_until_shutdown(self):
        # One poll with a full five-second wait, then shutdown mid-wait.
        self.mock_thread_manager.is_shutdown.side_effect = [False] * 7 + [True]
        self.fs.logger = Mock()

        with (
            patch.object(
                self.fs,
                "_check_repair_notifications",
                side_effect=RuntimeError("boom"),
            ) as check,
            patch("ytmusicfs.filesystem.time.sleep") as sleep,
        ):
            self.fs._poll_repair_notifications()

        self.assertEqual(check.call_count, 2)
        self.assertEqual(sleep.call_args_list, [call(1)] * 5)
        self.assertEqual(self.fs.logger.warning.call_count, 2)

    def test_poll_repair_notifications_exits_immediately_after_shutdown(self):
        self.mock_thread_manager.is_shutdown.return_value = True

        with patch.object(self.fs, "_check_repair_notifications") as check:
            self.fs._poll_repair_notifications()

        check.assert_not_called()

    @patch("ytmusicfs.filesystem.LikedSongsRepairer")
    def test_auto_repair_supports_playlist_paths_locally(self, mock_repairer_class):
        path = "/playlists/Mix/Artist - Song.m4a"
        repair = Mock()
        repair.old_video_id = "old"
        repair.new_video_id = "new"
        repair.path = path
        repair.old_track = {"videoId": "old"}
        repair.replacement = {"videoId": "new"}

        repairer = mock_repairer_class.return_value
        repairer._plan_one.return_value = repair
        self.run_tasks_inline()
        self.fs.hot_paths[path] = HotPath(attrs={"videoId": "old"}, video_id="old")

        result = self.fs._auto_repair_on_stream_unavailable("old", path)

        self.assertEqual(result, "new")
        mock_repairer_class.assert_called_once_with(
            RepairDependencies(
                client=self.mock_client,
                cache=self.mock_cache,
                processor=self.fs.processor,
                yt_dlp=self.mock_yt_dlp_utils,
                browser="brave",
                sync_account=False,
                logger=self.fs.logger,
            )
        )
        repairer._plan_one.assert_called_once_with({"videoId": "old", "path": path})
        repairer._replace_cached_liked_track.assert_called_once_with(
            "old", path, repair.old_track, repair.replacement
        )
        self.mock_cache.clear_unavailable_track.assert_called_once_with("old", path)
        self.mock_cache.record_repair_trigger.assert_called_once_with(
            [{"old_video_id": "old", "new_video_id": "new", "path": path}]
        )
        self.assertEqual(self.fs.hot_paths[path].video_id, "new")
        self.assertEqual(self.fs.hot_paths[path].attrs["videoId"], "new")

    @patch("ytmusicfs.filesystem.LikedSongsRepairer")
    def test_auto_repair_without_replacement_returns_none(self, mock_repairer_class):
        mock_repairer_class.return_value._plan_one.return_value = None
        self.run_tasks_inline()

        result = self.fs._auto_repair_on_stream_unavailable("old", "/albums/LP/a.m4a")

        self.assertIsNone(result)
        mock_repairer_class.return_value._plan_one.assert_called_once_with(
            {"videoId": "old", "path": "/albums/LP/a.m4a"}
        )
        self.assertEqual(self.mock_thread_manager.submit_task.call_args.args[0], "api")
        self.mock_cache.record_repair_trigger.assert_not_called()

    def test_auto_repair_skips_paths_outside_library_and_known_dead_tracks(self):
        self.assertIsNone(
            self.fs._auto_repair_on_stream_unavailable("v", "/.ytmusicfs/x.m4a")
        )
        self.mock_cache.is_no_replacement.return_value = True
        self.assertIsNone(
            self.fs._auto_repair_on_stream_unavailable("v", "/liked_songs/a.m4a")
        )

        self.mock_thread_manager.submit_task.assert_not_called()
        self.mock_cache.is_no_replacement.assert_called_once_with("v")

    def test_auto_repair_does_not_return_a_nonstring_worker_result(self):
        future = Future()
        future.set_result(23)
        self.mock_thread_manager.submit_task.return_value = future

        self.assertIsNone(
            self.fs._auto_repair_on_stream_unavailable("v", "/liked_songs/a.m4a")
        )

    def test_auto_repair_gives_up_after_timeout(self):
        future = Mock()
        future.result.side_effect = TimeoutError
        self.mock_thread_manager.submit_task.return_value = future

        self.assertIsNone(
            self.fs._auto_repair_on_stream_unavailable("v", "/liked_songs/a.m4a")
        )
        future.result.assert_called_once_with(timeout=10.0)

    def test_replace_hot_video_id_creates_entry_for_unlisted_path(self):
        self.fs._replace_hot_video_id("/liked_songs/new.m4a", "v2")

        entry = self.fs.hot_paths["/liked_songs/new.m4a"]
        self.assertEqual(entry.video_id, "v2")
        self.assertIsNone(entry.attrs)


if __name__ == "__main__":
    unittest.main()
