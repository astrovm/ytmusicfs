#!/usr/bin/env python3

import logging
import time
import unittest
from unittest.mock import ANY, Mock, call, patch

from ytmusicfs.content_fetcher import ContentFetcher, RefreshRequest
from ytmusicfs.dependencies import ContentFetcherDependencies

SAVED_REGISTRY = [
    {"name": "liked_songs", "id": "LM", "type": "liked_songs", "path": "/liked_songs"},
    {"name": "Mix", "id": "PL1", "type": "playlist", "path": "/playlists/Mix"},
]


def build_fetcher(cache: Mock, client: Mock) -> ContentFetcher:
    processor = Mock()
    processor.sanitize_filename.side_effect = lambda name: name
    return ContentFetcher(
        ContentFetcherDependencies(
            client=client,
            processor=processor,
            cache=cache,
            logger=logging.getLogger("test"),
            yt_dlp=Mock(),
            browser="brave",
        )
    )


class TestContentFetcher(unittest.TestCase):
    def setUp(self):
        # Create patches for initialization
        self.patcher_initialize = patch.object(
            ContentFetcher, "_initialize_playlist_registry"
        )
        self.mock_initialize = self.patcher_initialize.start()

        # Mock dependencies
        self.client = Mock()
        self.processor = Mock()
        self.cache = Mock()
        self.logger = logging.getLogger("test")
        self.yt_dlp_utils = Mock()

        # Configure mock behavior for common calls
        self.processor.sanitize_filename.side_effect = lambda x: x.lower().replace(
            " ", "_"
        )

        # Configure the cache mock to return proper values
        self.cache.get_refresh_metadata.return_value = (
            time.time() - 7200,
            "stale",
        )  # Return as stale by default
        self.cache.get_directory_listing_with_attrs.return_value = (
            {}
        )  # Empty directory listing
        self.cache.is_track_unavailable.return_value = False
        self.cache.get_unavailable_video_ids.return_value = set()
        self.cache.get_unavailable_tracks.return_value = []

        self.fetcher = ContentFetcher(
            ContentFetcherDependencies(
                client=self.client,
                processor=self.processor,
                cache=self.cache,
                logger=self.logger,
                yt_dlp=self.yt_dlp_utils,
                browser="brave",
            )
        )

        # Reset mocks for clean state in each test
        self.client.reset_mock()
        self.processor.reset_mock()
        self.cache.reset_mock()
        self.yt_dlp_utils.reset_mock()
        self.mock_initialize.reset_mock()

    def tearDown(self):
        self.patcher_initialize.stop()

    def test_empty_registry_can_answer_lookups_before_the_first_refresh(self):
        self.assertEqual(self.fetcher.PLAYLIST_REGISTRY, [])
        with patch.object(self.fetcher, "_set_playlist_registry") as rebuild:
            self.assertIsNone(self.fetcher.get_playlist_id_from_name("missing"))
            self.assertIsNone(
                self.fetcher.get_playlist_id_from_name("missing", "album")
            )
            self.assertIsNone(
                self.fetcher.get_playlist_entry_from_path("/albums/missing")
            )

        rebuild.assert_not_called()

    def test_initialize_playlist_registry_builds_liked_playlist_and_album_entries(
        self,
    ):
        # Re-enable the original method for this test
        self.patcher_initialize.stop()

        # Configure mocks
        self.client.get_library_playlists.return_value = [
            {"title": "My Playlist", "playlistId": "PL123"}
        ]
        self.client.get_library_albums.return_value = [
            {"title": "My Album", "browseId": "MPREb_456"}
        ]

        # Configure cache refresh metadata
        self.cache.get_refresh_metadata.return_value = (
            time.time() - 7200,
            "stale",
        )  # Old timestamp (2 hours ago), stale status

        # Clear existing registry for clean test
        self.fetcher.PLAYLIST_REGISTRY = []

        # Call the method directly
        self.fetcher._initialize_playlist_registry()

        # Verify registry content
        self.assertEqual(
            len(self.fetcher.PLAYLIST_REGISTRY), 3
        )  # Liked + playlist + album

        # Check for liked songs entry
        liked_entry = next(
            (p for p in self.fetcher.PLAYLIST_REGISTRY if p["type"] == "liked_songs"),
            None,
        )
        self.assertIsNotNone(liked_entry)
        self.assertEqual(liked_entry["id"], "LM")
        self.assertEqual(liked_entry["path"], "/liked_songs")

        # Check for playlist entry
        playlist_entry = next(
            (p for p in self.fetcher.PLAYLIST_REGISTRY if p["type"] == "playlist"), None
        )
        self.assertIsNotNone(playlist_entry)
        self.assertEqual(playlist_entry["id"], "PL123")
        self.assertEqual(playlist_entry["name"], "my_playlist")

        # Check for album entry
        album_entry = next(
            (p for p in self.fetcher.PLAYLIST_REGISTRY if p["type"] == "album"), None
        )
        self.assertIsNotNone(album_entry)
        self.assertEqual(album_entry["id"], "MPREb_456")
        self.assertEqual(album_entry["name"], "my_album")

        # Verify cache was updated
        self.cache.set_refresh_metadata.assert_called_once()

        # Restart the patch for other tests
        self.patcher_initialize = patch.object(
            ContentFetcher, "_initialize_playlist_registry"
        )
        self.mock_initialize = self.patcher_initialize.start()

    def test_initialize_playlist_registry_rebuilds_empty_registry_when_recent(self):
        """A fresh timestamp must not skip rebuilding an empty in-memory registry."""
        self.patcher_initialize.stop()

        self.client.get_library_playlists.return_value = [
            {"title": "My Playlist", "playlistId": "PL123"}
        ]
        self.client.get_library_albums.return_value = [
            {"title": "My Album", "browseId": "MPREb_456"}
        ]
        self.cache.get_refresh_metadata.return_value = (time.time(), "fresh")
        self.fetcher.PLAYLIST_REGISTRY = []

        self.fetcher._initialize_playlist_registry()

        self.assertEqual(
            self.fetcher.get_playlist_id_from_name(
                "my_playlist", type_filter="playlist"
            ),
            "PL123",
        )
        self.assertEqual(
            self.fetcher.get_playlist_id_from_name("my_album", type_filter="album"),
            "MPREb_456",
        )

        self.patcher_initialize = patch.object(
            ContentFetcher, "_initialize_playlist_registry"
        )
        self.mock_initialize = self.patcher_initialize.start()

    def test_initialize_playlist_registry_handles_malformed_entries(self):
        """Malformed library entries should not poison route lookups with None IDs."""
        self.patcher_initialize.stop()

        self.client.get_library_playlists.return_value = [
            {"title": "Broken Playlist"},
            {"title": ".", "playlistId": "PL_EMPTY"},
            {"title": "Good Playlist", "playlistId": "PL123"},
        ]
        self.client.get_library_albums.return_value = [
            {"title": "Broken Album"},
            {"title": ".", "browseId": "MPREb_EMPTY"},
            {"title": "Good Album", "browseId": "MPREb_456"},
        ]
        self.cache.get_refresh_metadata.return_value = (
            time.time() - 7200,
            "stale",
        )
        self.processor.sanitize_filename.side_effect = lambda title: (
            "" if title == "." else title.lower().replace(" ", "_")
        )
        self.fetcher.PLAYLIST_REGISTRY = []

        self.fetcher._initialize_playlist_registry()

        self.assertIsNone(
            self.fetcher.get_playlist_id_from_name(
                "broken_playlist", type_filter="playlist"
            )
        )
        self.assertIsNone(
            self.fetcher.get_playlist_id_from_name("broken_album", type_filter="album")
        )
        self.assertIsNone(
            self.fetcher.get_playlist_id_from_name("", type_filter="playlist")
        )
        self.assertIsNone(
            self.fetcher.get_playlist_id_from_name("", type_filter="album")
        )
        self.assertEqual(
            self.fetcher.get_playlist_id_from_name(
                "playlist_pl_empty", type_filter="playlist"
            ),
            "PL_EMPTY",
        )
        self.assertEqual(
            self.fetcher.get_playlist_id_from_name(
                "album_mpreb_empty", type_filter="album"
            ),
            "MPREb_EMPTY",
        )
        self.assertEqual(
            self.fetcher.get_playlist_id_from_name(
                "good_playlist", type_filter="playlist"
            ),
            "PL123",
        )
        self.assertEqual(
            self.fetcher.get_playlist_id_from_name("good_album", type_filter="album"),
            "MPREb_456",
        )

        self.patcher_initialize = patch.object(
            ContentFetcher, "_initialize_playlist_registry"
        )
        self.mock_initialize = self.patcher_initialize.start()

    def test_initialize_playlist_registry_keeps_cached_registry_on_partial_fetch(self):
        self.patcher_initialize.stop()

        cached_registry = [
            {
                "name": "liked_songs",
                "id": "LM",
                "type": "liked_songs",
                "path": "/liked_songs",
            },
            {
                "name": "miau",
                "id": "PL_MIAU",
                "type": "playlist",
                "path": "/playlists/miau",
            },
            {
                "name": "miku",
                "id": "PL_MIKU",
                "type": "playlist",
                "path": "/playlists/miku",
            },
            {
                "name": "album",
                "id": "MPREb_1",
                "type": "album",
                "path": "/albums/album",
            },
        ]
        self.cache.get.return_value = cached_registry
        self.client.get_library_playlists.return_value = [
            {"title": "miku", "playlistId": "PL_MIKU"}
        ]
        self.client.get_library_albums.return_value = []
        self.cache.get_refresh_metadata.return_value = (time.time() - 7200, "stale")
        self.fetcher.PLAYLIST_REGISTRY = []

        self.fetcher._initialize_playlist_registry()

        self.assertEqual(
            self.fetcher.get_playlist_id_from_name("miau", type_filter="playlist"),
            "PL_MIAU",
        )
        self.cache.set.assert_not_called()

        self.patcher_initialize = patch.object(
            ContentFetcher, "_initialize_playlist_registry"
        )
        self.mock_initialize = self.patcher_initialize.start()

    def test_readdir_playlist_root_caches_route_ids(self):
        self.fetcher.PLAYLIST_REGISTRY = [
            {
                "name": "miau",
                "id": "PL_MIAU",
                "type": "playlist",
                "path": "/playlists/miau",
            }
        ]
        self.fetcher.cache_directory_callback = Mock()
        self.cache.get_directory_listing_with_attrs.return_value = None

        result = self.fetcher.readdir_playlist_by_type("playlist", "/playlists")

        self.assertEqual(result, [".", "..", "miau"])
        self.fetcher.cache_directory_callback.assert_called_once()
        processed = self.fetcher.cache_directory_callback.call_args.args[1]
        self.assertEqual(processed[0]["playlistId"], "PL_MIAU")
        self.assertEqual(processed[0]["id"], "PL_MIAU")

    def test_fetch_playlist_content_processes_and_caches_fetched_tracks(self):
        # Configure the cache mock to return stale data
        self.cache.get_refresh_metadata.return_value = (
            time.time() - 7200,
            "stale",
        )  # Old timestamp (2 hours ago), stale status

        # Configure mocks
        self.yt_dlp_utils.extract_playlist_content.return_value = [
            {"id": "vid1", "title": "Song 1", "uploader": "Artist 1", "duration": 180},
            {"id": "vid2", "title": "Song 2", "uploader": "Artist 2", "duration": 240},
        ]

        self.processor.extract_track_info.side_effect = [
            {
                "title": "Song 1",
                "artist": "Artist 1",
                "videoId": "vid1",
                "duration_seconds": 180,
            },
            {
                "title": "Song 2",
                "artist": "Artist 2",
                "videoId": "vid2",
                "duration_seconds": 240,
            },
        ]

        # Cache module requires a side effect to avoid modifying real files
        self.cache.set.return_value = None

        # Call the method
        result = self.fetcher.fetch_playlist_content(
            "PL123", "/playlists/test", limit=2
        )

        # Verify expected calls
        self.yt_dlp_utils.extract_playlist_content.assert_called_once_with(
            "PL123", 2, "brave"
        )
        self.assertEqual(self.processor.extract_track_info.call_count, 2)

        # Verify results
        self.assertEqual(len(result), 2)
        self.assertIn("song_1.m4a", result[0].lower())
        self.assertIn("song_2.m4a", result[1].lower())

        # Verify cache operations
        self.assertEqual(self.cache.set.call_count, 1)  # Cache the result

    def test_fetch_album_content_uses_api_metadata(self):
        self.cache.get_refresh_metadata.return_value = (time.time() - 7200, "stale")
        self.client.get_album.return_value = {
            "title": "Album Name",
            "trackCount": 2,
            "tracks": [
                {
                    "videoId": "vid1",
                    "title": "Song 1",
                    "artists": [{"name": "Artist 1"}],
                    "duration": "3:00",
                },
                {"videoId": "vid2", "title": "Song 2"},
            ],
        }
        self.processor.extract_track_info.return_value = {
            "title": "Song 1",
            "artist": "Artist 1",
            "album": "Album Name",
            "videoId": "vid1",
            "duration_seconds": 180,
        }

        result = self.fetcher.fetch_playlist_content(
            "MPREb_123", "/albums/test", limit=1
        )

        self.assertEqual(result, ["artist_1_-_song_1.m4a"])
        self.client.get_album.assert_called_once_with("MPREb_123")
        self.yt_dlp_utils.extract_playlist_content.assert_not_called()
        self.processor.extract_track_info.assert_called_once()
        track_info = self.processor.extract_track_info.call_args.args[0]
        self.assertEqual(track_info["album"], "Album Name")
        self.assertNotIn("artist", track_info)
        self.cache.set_refresh_metadata.assert_called_with(
            "/albums/test_processed", ANY, "stale"
        )

    def test_fetch_regular_playlist_content_keeps_yt_dlp_path(self):
        self.cache.get_refresh_metadata.return_value = (time.time() - 7200, "stale")
        self.yt_dlp_utils.extract_playlist_content.return_value = [
            {"id": "vid1", "title": "Song 1", "uploader": "Artist 1", "duration": 180}
        ]
        self.yt_dlp_utils.get_last_playlist_total_count.return_value = 1
        self.processor.extract_track_info.return_value = {
            "title": "Song 1",
            "artist": "Artist 1",
            "videoId": "vid1",
            "duration_seconds": 180,
        }

        result = self.fetcher.fetch_playlist_content("PL123", "/playlists/test")

        self.assertEqual(result, ["artist_1_-_song_1.m4a"])
        self.yt_dlp_utils.extract_playlist_content.assert_called_once_with(
            "PL123", 10000, "brave"
        )
        self.client.get_album.assert_not_called()

    def test_fetch_playlist_content_missing_id_uses_cache(self):
        """Missing route IDs should degrade to cached entries instead of crashing."""
        cached_tracks = [{"filename": "cached_song.m4a", "videoId": "vid1"}]
        self.cache.get.side_effect = {"/albums/broken_processed": cached_tracks}.get
        self.fetcher.cache_directory_callback = Mock()

        result = self.fetcher.fetch_playlist_content(None, "/albums/broken", limit=2)

        self.assertEqual(result, ["cached_song.m4a"])
        self.yt_dlp_utils.extract_playlist_content.assert_not_called()
        self.fetcher.cache_directory_callback.assert_called_once_with(
            "/albums/broken", cached_tracks
        )

    def test_fetch_playlist_content_missing_id_refreshes_registry_once(self):
        self.fetcher.PLAYLIST_REGISTRY = []
        self.cache.get.side_effect = {
            "/playlists/miau_processed": [{"filename": "old.m4a"}]
        }.get

        def refresh_registry(force_refresh=False):
            self.assertTrue(force_refresh)
            self.fetcher.PLAYLIST_REGISTRY = [
                {
                    "name": "miau",
                    "id": "PL_MIAU",
                    "type": "playlist",
                    "path": "/playlists/miau",
                }
            ]

        self.fetcher._initialize_playlist_registry = Mock(side_effect=refresh_registry)
        self.yt_dlp_utils.extract_playlist_content.return_value = [{"id": "vid1"}]
        self.yt_dlp_utils.get_last_playlist_total_count.return_value = 1
        self.processor.extract_track_info.return_value = {
            "artist": "New",
            "title": "Song",
            "videoId": "vid1",
        }
        self.fetcher.cache_directory_callback = Mock()

        result = self.fetcher.fetch_playlist_content(
            None, "/playlists/miau", limit=2, force_refresh=True
        )

        self.assertEqual(result, ["new_-_song.m4a"])
        self.yt_dlp_utils.extract_playlist_content.assert_called_once_with(
            "PL_MIAU", 2, "brave"
        )
        self.fetcher.cache_directory_callback.assert_called_once_with(
            "/playlists/miau",
            [
                {
                    "artist": "New",
                    "title": "Song",
                    "videoId": "vid1",
                    "filename": "new_-_song.m4a",
                    "is_directory": False,
                }
            ],
        )

    def test_stale_content_read_uses_existing_tracks(self):
        cached_tracks = [{"filename": "cached_song.m4a", "videoId": "vid1"}]
        self.cache.get.return_value = cached_tracks
        self.cache.get_refresh_metadata.return_value = (time.time() - 7200, "stale")

        result = self.fetcher.fetch_playlist_content("LM", "/liked_songs")

        self.assertEqual(result, ["cached_song.m4a"])
        self.yt_dlp_utils.extract_playlist_content.assert_not_called()

    def test_liked_songs_use_yt_dlp_with_total_count_guard(self):
        self.cache.get_refresh_metadata.return_value = (time.time() - 7200, "stale")
        self.yt_dlp_utils.extract_playlist_content.return_value = [
            {"id": "vid1", "title": "Song 1", "uploader": "Artist 1", "duration": 180}
        ]
        self.yt_dlp_utils.get_last_playlist_total_count.return_value = 1
        self.processor.extract_track_info.return_value = {
            "title": "Song 1",
            "artist": "Artist 1",
            "videoId": "vid1",
            "duration_seconds": 180,
        }

        result = self.fetcher.fetch_playlist_content("LM", "/liked_songs", limit=10000)

        self.assertEqual(result, ["artist_1_-_song_1.m4a"])
        self.client.get_liked_songs.assert_not_called()
        self.yt_dlp_utils.extract_playlist_content.assert_called_once_with(
            "LM", 10000, "brave"
        )

    def test_force_refresh_replaces_liked_songs_when_fetch_is_complete(self):
        self.cache.get.return_value = [
            {"filename": "old.m4a", "videoId": "old"},
        ]
        self.cache.get_refresh_metadata.return_value = (time.time() - 7200, "stale")
        self.yt_dlp_utils.extract_playlist_content.return_value = [
            {"id": "new", "title": "New Song", "uploader": "Artist", "duration": 180}
        ]
        self.yt_dlp_utils.get_last_playlist_total_count.return_value = 1
        self.processor.extract_track_info.return_value = {
            "title": "New Song",
            "artist": "Artist",
            "videoId": "new",
            "duration_seconds": 180,
        }

        result = self.fetcher.fetch_playlist_content(
            "LM", "/liked_songs", force_refresh=True
        )

        self.assertEqual(result, ["artist_-_new_song.m4a"])
        cached_tracks = self.cache.set.call_args.args[1]
        self.assertEqual([track["videoId"] for track in cached_tracks], ["new"])

    def test_known_partial_fetch_stays_stale(self):
        self.cache.get_refresh_metadata.return_value = (time.time() - 7200, "stale")
        self.yt_dlp_utils.extract_playlist_content.return_value = [
            {"id": "vid1", "title": "Song 1", "uploader": "Artist 1", "duration": 180}
        ]
        self.yt_dlp_utils.get_last_playlist_total_count.return_value = 10
        self.processor.extract_track_info.return_value = {
            "title": "Song 1",
            "artist": "Artist 1",
            "videoId": "vid1",
            "duration_seconds": 180,
        }

        result = self.fetcher.fetch_playlist_content(
            "PL123", "/playlists/test", limit=10000
        )

        self.assertEqual(result, ["artist_1_-_song_1.m4a"])
        self.cache.set_refresh_metadata.assert_any_call(
            "/playlists/test_processed", ANY, "stale"
        )

    def test_fetch_below_retry_complete_ratio_stays_stale(self):
        fetched_tracks = [
            {
                "id": f"vid{i}",
                "title": f"Song {i}",
                "uploader": "Artist",
                "duration": 180,
            }
            for i in range(9)
        ]
        processed_tracks = [
            {
                "title": f"Song {i}",
                "artist": "Artist",
                "videoId": f"vid{i}",
                "duration_seconds": 180,
            }
            for i in range(9)
        ]
        self.cache.get_refresh_metadata.return_value = (time.time() - 7200, "stale")
        self.yt_dlp_utils.extract_playlist_content.return_value = fetched_tracks
        self.yt_dlp_utils.get_last_playlist_total_count.return_value = 10
        self.processor.extract_track_info.side_effect = processed_tracks

        self.fetcher.fetch_playlist_content("PL123", "/playlists/test", limit=10000)

        self.cache.set_refresh_metadata.assert_any_call(
            "/playlists/test_processed", ANY, "stale"
        )

    def test_known_partial_fetch_does_not_replace_larger_cache(self):
        cached_tracks = [
            {"filename": f"cached_{i}.m4a", "videoId": f"cached_{i}"} for i in range(5)
        ]
        self.cache.get.return_value = cached_tracks
        self.cache.get_refresh_metadata.return_value = (time.time() - 7200, "stale")
        self.yt_dlp_utils.extract_playlist_content.return_value = [
            {"id": "vid1", "title": "Song 1", "uploader": "Artist 1", "duration": 180}
        ]
        self.yt_dlp_utils.get_last_playlist_total_count.return_value = 10
        self.processor.extract_track_info.return_value = {
            "title": "Song 1",
            "artist": "Artist 1",
            "videoId": "vid1",
            "duration_seconds": 180,
        }

        result = self.fetcher.fetch_playlist_content(
            "PL123", "/playlists/test", limit=10000, force_refresh=True
        )

        self.assertEqual(result, [track["filename"] for track in cached_tracks])
        self.cache.set.assert_not_called()

    def test_known_partial_fetch_merges_with_smaller_cache(self):
        cached_tracks = [
            {"filename": "cached_1.m4a", "videoId": "cached_1"},
        ]
        fetched_tracks = [
            {"id": "vid1", "title": "Song 1", "uploader": "Artist 1", "duration": 180},
            {"id": "vid2", "title": "Song 2", "uploader": "Artist 2", "duration": 180},
            {"id": "vid3", "title": "Song 3", "uploader": "Artist 3", "duration": 180},
        ]
        processed_tracks = [
            {
                "title": "Song 1",
                "artist": "Artist 1",
                "videoId": "vid1",
                "duration_seconds": 180,
            },
            {
                "title": "Song 2",
                "artist": "Artist 2",
                "videoId": "vid2",
                "duration_seconds": 180,
            },
            {
                "title": "Song 3",
                "artist": "Artist 3",
                "videoId": "vid3",
                "duration_seconds": 180,
            },
        ]
        self.cache.get.return_value = cached_tracks
        self.cache.get_refresh_metadata.return_value = (time.time() - 7200, "stale")
        self.yt_dlp_utils.extract_playlist_content.return_value = fetched_tracks
        self.yt_dlp_utils.get_last_playlist_total_count.return_value = 10
        self.processor.extract_track_info.side_effect = processed_tracks

        result = self.fetcher.fetch_playlist_content(
            "PL123", "/playlists/test", limit=10000, force_refresh=True
        )

        self.assertEqual(
            result,
            [
                "artist_1_-_song_1.m4a",
                "artist_2_-_song_2.m4a",
                "artist_3_-_song_3.m4a",
                "cached_1.m4a",
            ],
        )
        cached_value = self.cache.set.call_args.args[1]
        self.assertEqual(
            [track["videoId"] for track in cached_value],
            [
                "vid1",
                "vid2",
                "vid3",
                "cached_1",
            ],
        )

    def test_readdir_playlist_by_type_serves_cached_root_listings(self):
        # Configure mock state
        self.fetcher.PLAYLIST_REGISTRY = [
            {
                "name": "liked_songs",
                "id": "LM",
                "type": "liked_songs",
                "path": "/liked_songs",
            },
            {
                "name": "my_playlist",
                "id": "PL123",
                "type": "playlist",
                "path": "/playlists/my_playlist",
            },
            {
                "name": "another_playlist",
                "id": "PL456",
                "type": "playlist",
                "path": "/playlists/another_playlist",
            },
            {
                "name": "my_album",
                "id": "MPREb_456",
                "type": "album",
                "path": "/albums/my_album",
            },
        ]

        # Configure cache mock to return directory listing
        # When there is a cached listing, the method returns those entries
        self.cache.get_directory_listing_with_attrs.return_value = {
            ".": {"is_dir": True},
            "..": {"is_dir": True},
            "my_playlist": {"is_dir": True},
            "another_playlist": {"is_dir": True},
        }

        # Test playlists directory
        result = self.fetcher.readdir_playlist_by_type("playlist", "/playlists")

        # The result will contain at least ".", "..", and should include the playlists
        self.assertIn(".", result)
        self.assertIn("..", result)
        self.assertIn("my_playlist", result)
        self.assertIn("another_playlist", result)

        # Configure cache mock for albums
        self.cache.get_directory_listing_with_attrs.return_value = {
            ".": {"is_dir": True},
            "..": {"is_dir": True},
            "my_album": {"is_dir": True},
        }

        # Test albums directory
        result = self.fetcher.readdir_playlist_by_type("album", "/albums")

        # The result will contain at least ".", "..", and should include the album
        self.assertIn(".", result)
        self.assertIn("..", result)
        self.assertIn("my_album", result)

    def test_readdir_playlist_by_type_filters_unavailable_tracks(self):
        self.cache.get_directory_listing_with_attrs.return_value = {
            "good.m4a": {"videoId": "good"},
            "bad.m4a": {"videoId": "bad"},
        }
        self.cache.get_unavailable_video_ids.return_value = {"bad"}

        # Use "playlist" type because cached listings are still served for
        # playlist/album roots; /liked_songs bypasses the stale listing cache
        # and goes through refresh_content instead.
        result = self.fetcher.readdir_playlist_by_type("playlist", "/playlists")

        self.assertEqual(result, [".", "..", "good.m4a"])
        self.cache.is_track_unavailable.assert_not_called()

    def test_readdir_liked_songs_uses_cache_without_network(self):
        cached = [{"filename": "song.m4a", "videoId": "new"}]
        self.cache.get.side_effect = {"/liked_songs_processed": cached}.get
        self.fetcher.cache_directory_callback = Mock()
        self.cache.get_unavailable_tracks.return_value = [
            {"videoId": "old", "path": "/liked_songs/song.m4a"}
        ]

        result = self.fetcher.readdir_playlist_by_type("liked_songs")

        self.assertEqual(result, [".", "..", "song.m4a"])
        self.cache.get_directory_listing_with_attrs.assert_called_once_with(
            "/liked_songs"
        )
        self.fetcher.cache_directory_callback.assert_called_once_with(
            "/liked_songs", cached
        )
        self.yt_dlp_utils.extract_playlist_content.assert_not_called()
        self.client.search.assert_not_called()

    @patch("ytmusicfs.repair.LikedSongsRepairer")
    def test_automatic_liked_songs_refresh_repairs_locally(self, mock_repairer_class):
        self.fetcher.PLAYLIST_REGISTRY = [
            {
                "name": "liked_songs",
                "id": "LM",
                "type": "liked_songs",
                "path": "/liked_songs",
            }
        ]
        self.cache.get.side_effect = {
            "/liked_songs_processed": [{"filename": "old.m4a", "videoId": "old"}]
        }.get
        self.cache.get_unavailable_tracks.return_value = [
            {"videoId": "old", "path": "/liked_songs/song.m4a"}
        ]
        self.yt_dlp_utils.extract_playlist_content.return_value = [{"id": "new"}]
        self.yt_dlp_utils.get_last_playlist_total_count.side_effect = {"LM": 10}.get
        self.processor.extract_track_info.return_value = {
            "videoId": "new",
            "artist": "A",
            "title": "T",
        }
        self.fetcher.cache_directory_callback = Mock()
        mock_repairer = mock_repairer_class.return_value
        mock_repairer.repair.return_value = {
            "checked": 1,
            "repaired": 1,
            "skipped": 0,
            "failed": 0,
        }

        self.fetcher.refresh_liked_songs_automatic()

        self.yt_dlp_utils.extract_playlist_content.assert_called_once_with(
            "LM", 10000, "brave"
        )
        mock_repairer_class.assert_called_once()
        dependencies = mock_repairer_class.call_args.args[0]
        self.assertFalse(dependencies.sync_account)
        self.assertIs(dependencies.client, self.client)
        self.assertIs(dependencies.cache, self.cache)
        self.assertIs(dependencies.processor, self.processor)
        self.assertIs(dependencies.yt_dlp, self.yt_dlp_utils)
        self.assertEqual(dependencies.browser, "brave")
        self.assertIs(dependencies.logger, self.logger)
        self.cache.set_refresh_metadata.assert_called_with(
            "/liked_songs_processed", ANY, "stale"
        )
        path, tracks = self.fetcher.cache_directory_callback.call_args.args
        self.assertEqual(path, "/liked_songs")
        self.assertEqual([track["videoId"] for track in tracks], ["new", "old"])

    @patch("ytmusicfs.repair.LikedSongsRepairer")
    def test_local_repair_succeeds_only_when_a_track_is_repaired(self, repairer):
        self.cache.get_unavailable_tracks.return_value = [
            {"path": "/liked_songs/old.m4a"}
        ]
        repairer.return_value.repair.side_effect = [{"repaired": 0}, {"repaired": 1}]

        self.assertFalse(self.fetcher._repair_unavailable_liked_songs_locally())
        self.assertTrue(self.fetcher._repair_unavailable_liked_songs_locally())

    def test_get_playlist_id_from_name_honors_type_filter(self):
        # Configure mock state
        self.fetcher.PLAYLIST_REGISTRY = [
            {
                "name": "liked_songs",
                "id": "LM",
                "type": "liked_songs",
                "path": "/liked_songs",
            },
            {
                "name": "my_playlist",
                "id": "PL123",
                "type": "playlist",
                "path": "/playlists/my_playlist",
            },
            {
                "name": "my_album",
                "id": "MPREb_456",
                "type": "album",
                "path": "/albums/my_album",
            },
        ]

        # Test finding by name
        playlist_id = self.fetcher.get_playlist_id_from_name("my_playlist")
        self.assertEqual(playlist_id, "PL123")

        # Test finding by name with type filter
        playlist_id = self.fetcher.get_playlist_id_from_name(
            "my_album", type_filter="album"
        )
        self.assertEqual(playlist_id, "MPREb_456")

        # Test not finding
        playlist_id = self.fetcher.get_playlist_id_from_name("nonexistent")
        self.assertIsNone(playlist_id)

        # Test type filter excludes results
        playlist_id = self.fetcher.get_playlist_id_from_name(
            "my_playlist", type_filter="album"
        )
        self.assertIsNone(playlist_id)

    def test_fetch_playlist_content_skips_podcast_playlist(self):
        self.assertEqual(self.fetcher.fetch_playlist_content("SE", "/playlists/p"), [])

        self.cache.get.assert_not_called()
        self.yt_dlp_utils.extract_playlist_content.assert_not_called()

    def test_fetch_playlist_content_missing_id_without_cache_returns_empty(self):
        self.fetcher.PLAYLIST_REGISTRY = []
        self.cache.get.return_value = None

        with self.assertLogs("test", level="ERROR"):
            result = self.fetcher.fetch_playlist_content(None, "/playlists/gone")

        self.assertEqual(result, [])
        self.yt_dlp_utils.extract_playlist_content.assert_not_called()

    def test_refresh_liked_songs_automatic_without_registry_entry_does_nothing(self):
        self.fetcher.PLAYLIST_REGISTRY = []

        with self.assertLogs("test", level="ERROR"):
            self.fetcher.refresh_liked_songs_automatic()

        self.yt_dlp_utils.extract_playlist_content.assert_not_called()

    def test_repair_unavailable_liked_songs_skips_without_liked_failures(self):
        self.cache.get_unavailable_tracks.return_value = [
            {"videoId": "x", "path": "/playlists/Mix/a.m4a"},
            {"videoId": "missing"},
            {"videoId": "empty", "path": ""},
            {"videoId": "null", "path": None},
        ]

        with patch("ytmusicfs.repair.LikedSongsRepairer") as repairer_class:
            self.assertFalse(self.fetcher._repair_unavailable_liked_songs_locally())

        repairer_class.assert_not_called()

    def test_readdir_playlist_by_type_derives_directory_from_type(self):
        self.cache.get_directory_listing_with_attrs.return_value = {"a": {}}

        self.assertEqual(
            self.fetcher.readdir_playlist_by_type("album"), [".", "..", "a"]
        )
        self.cache.get_directory_listing_with_attrs.assert_called_once_with("/albums")

        self.cache.get_directory_listing_with_attrs.reset_mock()
        self.assertEqual(
            self.fetcher.readdir_playlist_by_type("playlist"), [".", "..", "a"]
        )
        self.cache.get_directory_listing_with_attrs.assert_called_once_with(
            "/playlists"
        )

    def test_readdir_playlist_by_type_rejects_unknown_type(self):
        for entry_type in (None, "", "podcast"):
            with (
                self.subTest(entry_type=entry_type),
                self.assertLogs("test", level="ERROR"),
            ):
                result = self.fetcher.readdir_playlist_by_type(entry_type)
                self.assertEqual(result, [".", ".."])
        self.cache.get_directory_listing_with_attrs.assert_not_called()

    def test_readdir_liked_songs_without_cached_tracks_returns_empty(self):
        self.cache.get.return_value = None

        result = self.fetcher.readdir_playlist_by_type("liked_songs", "/liked_songs")

        self.assertEqual(result, [".", ".."])

    def test_readdir_liked_songs_hides_unavailable_tracks(self):
        self.cache.get.return_value = [
            {"filename": "ok.m4a", "videoId": "ok"},
            {"filename": "gone.m4a", "videoId": "gone"},
        ]
        self.cache.get_unavailable_video_ids.return_value = {"gone"}

        result = self.fetcher.readdir_playlist_by_type("liked_songs", "/liked_songs")

        self.assertEqual(result, [".", "..", "ok.m4a"])

    def test_readdir_albums_root_rebuilds_listing_with_browse_ids(self):
        self.fetcher.PLAYLIST_REGISTRY = [
            {"name": "alb", "id": "MPREb_1", "type": "album", "path": "/albums/alb"}
        ]
        self.fetcher.cache_directory_callback = Mock()
        self.cache.get_directory_listing_with_attrs.return_value = None

        result = self.fetcher.readdir_playlist_by_type("album", "/albums")

        self.assertEqual(result, [".", "..", "alb"])
        processed = self.fetcher.cache_directory_callback.call_args.args[1]
        self.assertEqual(
            processed,
            [
                {
                    "filename": "alb",
                    "is_directory": True,
                    "id": "MPREb_1",
                    "browseId": "MPREb_1",
                }
            ],
        )
        self.cache.set_refresh_metadata.assert_called_once_with(
            "/albums_listing", ANY, "fresh"
        )

    def test_readdir_root_without_registry_entries_returns_empty(self):
        self.fetcher.PLAYLIST_REGISTRY = []
        self.cache.get_directory_listing_with_attrs.return_value = None

        with self.assertLogs("test", level="WARNING"):
            result = self.fetcher.readdir_playlist_by_type("album", "/albums")

        self.assertEqual(result, [".", ".."])
        self.cache.set_refresh_metadata.assert_not_called()

    def test_get_playlist_entry_from_path_uses_rebuilt_index(self):
        entry = {"name": "m", "id": "PL1", "type": "playlist", "path": "/playlists/m"}
        self.fetcher.PLAYLIST_REGISTRY = [entry]

        self.assertEqual(
            self.fetcher.get_playlist_entry_from_path("/playlists/m"), entry
        )
        self.assertIsNone(self.fetcher.get_playlist_entry_from_path("/playlists/x"))

    def test_get_expected_total_count_requires_id_and_int(self):
        self.assertIsNone(self.fetcher._get_expected_total_count(""))
        self.yt_dlp_utils.get_last_playlist_total_count.return_value = "10"
        self.assertIsNone(self.fetcher._get_expected_total_count("PL1"))
        self.yt_dlp_utils.get_last_playlist_total_count.return_value = 10
        self.assertEqual(self.fetcher._get_expected_total_count("PL1"), 10)
        self.yt_dlp_utils.get_last_playlist_total_count.assert_has_calls(
            [call("PL1"), call("PL1")]
        )


class TestContentFetcherApiTracks(unittest.TestCase):
    def test_api_track_count_requires_int(self):
        self.assertEqual(ContentFetcher._api_track_count({"trackCount": 3}), 3)
        self.assertIsNone(ContentFetcher._api_track_count({"trackCount": "3"}))
        self.assertIsNone(ContentFetcher._api_track_count(None))

    def test_api_track_entries_rejects_malformed_results(self):
        self.assertEqual(ContentFetcher._api_track_entries(None, 10), [])
        self.assertEqual(ContentFetcher._api_track_entries({"tracks": "x"}, 10), [])
        for result in ({}, {"tracks": None}, {"tracks": []}):
            for limit in (-1, 0, 10):
                with self.subTest(result=result, limit=limit):
                    self.assertEqual(
                        ContentFetcher._api_track_entries(result, limit), []
                    )

    def test_api_track_entries_fills_album_and_year_without_overwriting(self):
        result = {
            "title": "Album",
            "year": "1999",
            "tracks": [
                "junk",
                {"title": "no id"},
                {"videoId": "a"},
                {"videoId": "b", "album": {"name": "Own"}, "year": "2001"},
                {"videoId": "c"},
            ],
        }

        entries = ContentFetcher._api_track_entries(result, 4)

        self.assertEqual(
            entries,
            [
                {"videoId": "a", "album": "Album", "year": "1999"},
                {"videoId": "b", "album": {"name": "Own"}, "year": "2001"},
            ],
        )

    def test_api_track_entries_without_album_title_or_year(self):
        result = {"title": {"runs": []}, "tracks": [{"videoId": "a"}]}

        self.assertEqual(
            ContentFetcher._api_track_entries(result, 10), [{"videoId": "a"}]
        )


class TestContentFetcherRefresh(unittest.TestCase):
    def setUp(self):
        self.cache = Mock()
        self.cache.get.return_value = SAVED_REGISTRY
        self.fetcher = build_fetcher(self.cache, Mock())
        self.fetcher.cache_directory_callback = Mock()
        self.fetcher.processor.extract_track_info.side_effect = lambda info: {
            "videoId": info["videoId"],
            "artist": info.get("artist", "A"),
            "title": info.get("title", "T"),
        }
        self.cache.reset_mock()

    def _request(self, fetch_tracks, expected_total=None, force=True):
        return RefreshRequest(
            cache_key="/playlists/Mix_processed",
            fetch_tracks=fetch_tracks,
            path="/playlists/Mix",
            force=force,
            expected_total=expected_total,
        )

    def test_refresh_content_keeps_cached_tracks_when_fetch_raises(self):
        cached = [{"filename": "a.m4a", "videoId": "a"}]
        self.cache.get.return_value = cached

        with self.assertLogs("test", level="ERROR"):
            result = self.fetcher.refresh_content(
                self._request(Mock(side_effect=RuntimeError("offline")))
            )

        self.assertIs(result, cached)
        self.cache.set_refresh_metadata.assert_called_with(
            "/playlists/Mix_processed", ANY, "stale"
        )
        self.cache.set.assert_not_called()

    def test_refresh_content_keeps_cached_tracks_when_fetch_is_empty(self):
        cached = [{"filename": "a.m4a", "videoId": "a"}]
        self.cache.get.return_value = cached

        with self.assertLogs("test", level="WARNING") as logs:
            result = self.fetcher.refresh_content(self._request(Mock(return_value=[])))

        self.assertIs(result, cached)
        self.cache.set_refresh_metadata.assert_called_with(
            "/playlists/Mix_processed", ANY, "stale"
        )
        self.cache.set.assert_not_called()
        self.assertEqual([record.levelno for record in logs.records], [logging.WARNING])
        self.assertIn("no content", logs.records[0].getMessage().lower())

    def test_refresh_content_merges_equal_sized_partial_fetch(self):
        cached = [{"filename": "a.m4a", "videoId": "a"}]
        self.cache.get.return_value = cached
        fetch = Mock(return_value=[{"videoId": "b"}])

        result = self.fetcher.refresh_content(
            self._request(fetch, expected_total=lambda: 10)
        )

        self.assertEqual([track["videoId"] for track in result], ["b", "a"])

    def test_refresh_content_keeps_larger_cache_on_partial_fetch(self):
        cached = [
            {"filename": f"{video}.m4a", "videoId": video} for video in ("a", "b")
        ]
        self.cache.get.return_value = cached
        fetch = Mock(return_value=[{"videoId": "c"}])

        with (
            patch("ytmusicfs.content_fetcher.time.time", return_value=5000),
            self.assertLogs("test", level="WARNING") as logs,
        ):
            result = self.fetcher.refresh_content(
                self._request(fetch, expected_total=lambda: 10)
            )

        self.assertIs(result, cached)
        self.cache.set.assert_not_called()
        self.assertTrue(
            all(record.levelno == logging.WARNING for record in logs.records)
        )
        reason, _, details = logs.records[-1].getMessage().partition(" for ")
        self.assertTrue(reason.endswith("1"))
        self.assertIn("/playlists/Mix", details)
        self.assertIn("keeping 2 cached tracks", details)
        self.cache.set_refresh_metadata.assert_has_calls(
            [
                call("/playlists/Mix_processed", 5000, "pending"),
                call("/playlists/Mix_processed", 5000, "stale"),
            ]
        )

    def test_refresh_content_replaces_cache_at_completion_boundary(self):
        self.cache.get.side_effect = {
            "/playlists/Mix_processed": [{"filename": "old.m4a", "videoId": "old"}]
        }.get
        fetched = [{"videoId": str(index), "duration": index} for index in range(19)]
        fetch = Mock(return_value=fetched)

        with (
            patch("ytmusicfs.content_fetcher.time.time", return_value=5000),
            self.assertLogs("test", level="INFO") as logs,
        ):
            result = self.fetcher.refresh_content(
                self._request(fetch, expected_total=lambda: 20)
            )

        self.assertEqual(
            [track["videoId"] for track in result], [str(index) for index in range(19)]
        )
        self.cache.set.assert_called_once_with("/playlists/Mix_processed", result)
        self.fetcher.cache_directory_callback.assert_called_once_with(
            "/playlists/Mix", result
        )
        self.cache.set_refresh_metadata.assert_has_calls(
            [
                call("/playlists/Mix_processed", 5000, "pending"),
                call("/playlists/Mix_processed", 5000, "fresh"),
            ]
        )
        self.cache.set_durations_batch.assert_called_once_with(
            {str(index): index for index in range(19)}
        )
        self.assertFalse(
            any(record.getMessage().startswith("Merged ") for record in logs.records)
        )

    def test_refresh_content_serves_cache_with_unknown_refresh_age(self):
        cached = [{"filename": "a.m4a", "videoId": "a"}]
        self.cache.get.return_value = cached
        self.cache.get_refresh_metadata.return_value = (None, None)
        fetch = Mock()

        with self.assertLogs("test", level="DEBUG") as log:
            result = self.fetcher.refresh_content(self._request(fetch, force=False))

        self.assertEqual(
            result, [{"filename": "a.m4a", "videoId": "a", "is_directory": False}]
        )
        fetch.assert_not_called()
        self.assertIn("last refresh: unknown", log.output[0])
        self.fetcher.cache_directory_callback.assert_called_once_with(
            "/playlists/Mix", result
        )

    def test_refresh_content_uses_age_from_requested_cache_key(self):
        self.cache.get.return_value = [{"filename": "a.m4a", "videoId": "a"}]
        self.cache.get_refresh_metadata.side_effect = lambda key: (
            (4000, "fresh") if key == "/playlists/Mix_processed" else (None, None)
        )

        with (
            patch("ytmusicfs.content_fetcher.time.time", return_value=4060),
            self.assertLogs("test", level="DEBUG") as log,
        ):
            self.fetcher.refresh_content(self._request(Mock(), force=False))

        self.assertTrue(log.output[0].endswith("last refresh: 60s ago)"))

    def test_refresh_content_skips_entries_without_video_id(self):
        self.cache.get.return_value = None
        fetched = [
            None,
            {},
            {"title": "no id", "duration": 120},
            {"id": "v1", "title": "Song", "duration": 200, "uploader": "Up"},
        ]

        result = self.fetcher.refresh_content(self._request(Mock(return_value=fetched)))

        self.assertEqual([track["videoId"] for track in result], ["v1"])
        self.cache.set_durations_batch.assert_called_once_with({"v1": 200})
        info = self.fetcher.processor.extract_track_info.call_args.args[0]
        self.assertEqual(info["artist"], "Up")
        self.assertEqual(info["duration_seconds"], 200)

    def test_refresh_content_preserves_existing_metadata_and_fills_the_unknown_artist(
        self,
    ):
        self.cache.get.return_value = None
        fetched = [
            {
                "videoId": "a",
                "duration_seconds": 30,
                "duration": 60,
                "artist": "Original",
                "uploader": "Elsewhere",
            },
            {"videoId": "b", "duration": "1:00"},
        ]

        result = self.fetcher.refresh_content(self._request(Mock(return_value=fetched)))

        processed = [
            item.args[0]
            for item in self.fetcher.processor.extract_track_info.call_args_list
        ]
        self.assertEqual(processed[0]["duration_seconds"], 30)
        self.assertEqual(processed[0]["artist"], "Original")
        self.assertNotIn("duration_seconds", processed[1])
        self.assertEqual(processed[1]["artist"], "Unknown Artist")
        self.assertEqual([track["is_directory"] for track in result], [False, False])

    def test_refresh_content_merge_deduplicates_by_video_id(self):
        cached = [
            {"filename": "a.m4a", "videoId": "a"},
            {"filename": "local.m4a"},
            {"filename": "b.m4a", "videoId": "b"},
        ]
        self.cache.get.return_value = cached
        fetched = [
            {"videoId": "a"},
            {"videoId": "c"},
            {"videoId": "d"},
            {"videoId": "e"},
        ]

        result = self.fetcher.refresh_content(
            self._request(Mock(return_value=fetched), expected_total=lambda: 100)
        )

        self.assertEqual(
            [track.get("videoId") for track in result], ["a", "c", "d", "e", None, "b"]
        )
        self.cache.set_refresh_metadata.assert_called_with(
            "/playlists/Mix_processed", ANY, "stale"
        )

    def test_cache_directory_listing_without_callback_logs_warning(self):
        self.fetcher.cache_directory_callback = None

        with self.assertLogs("test", level="WARNING"):
            self.fetcher._cache_directory_listing_with_attrs("/x", [])


class TestContentFetcherRegistryStartup(unittest.TestCase):
    def setUp(self):
        self.cache = Mock()
        self.cache.get_refresh_metadata.return_value = (None, None)
        self.cache.get_directory_listing_with_attrs.return_value = None
        self.client = Mock()
        self.client.get_library_playlists.return_value = [
            {"title": "Mix", "playlistId": "PL1"},
            {"title": "New", "playlistId": "PL2"},
        ]
        self.client.get_library_albums.return_value = []

    def test_saved_registry_skips_network_at_startup(self):
        self.cache.get.return_value = SAVED_REGISTRY

        fetcher = build_fetcher(self.cache, self.client)

        self.assertTrue(fetcher.registry_loaded_from_cache)
        self.assertIsNone(fetcher.cache_directory_callback)
        self.assertEqual(fetcher.get_playlist_id_from_name("Mix", "playlist"), "PL1")
        self.client.get_library_playlists.assert_not_called()

    def test_first_mount_without_saved_registry_fetches(self):
        self.cache.get.return_value = None

        fetcher = build_fetcher(self.cache, self.client)

        self.assertFalse(fetcher.registry_loaded_from_cache)
        self.client.get_library_playlists.assert_called_once()
        self.assertEqual(fetcher.get_playlist_id_from_name("New", "playlist"), "PL2")

    def test_refresh_library_roots_republishes_root_listings(self):
        self.cache.get.return_value = SAVED_REGISTRY
        self.client.get_library_albums.return_value = [
            {"title": "Live", "browseId": "MPREb_1"}
        ]
        self.cache.get_refresh_metadata.side_effect = {
            "playlist_registry": (4999, "fresh")
        }.get
        fetcher = build_fetcher(self.cache, self.client)
        published: dict[str, list[str]] = {}
        fetcher.cache_directory_callback = lambda path, tracks: published.update(
            {path: [track["filename"] for track in tracks]}
        )

        with patch("ytmusicfs.content_fetcher.time.time", return_value=5000):
            fetcher.refresh_library_roots()

        self.client.get_library_playlists.assert_called_once_with(limit=1000)
        self.client.get_library_albums.assert_called_once_with(limit=1000)
        self.assertEqual(published["/playlists"], ["Mix", "New"])
        self.assertEqual(published["/albums"], ["Live"])
        self.assertEqual(
            fetcher.get_playlist_entry_from_path("/albums/Live")["id"], "MPREb_1"
        )
        self.assertEqual(fetcher.get_playlist_id_from_name("New", "playlist"), "PL2")
        self.cache.set_refresh_metadata.assert_has_calls(
            [
                call("playlist_registry", 5000, "fresh"),
                call("/playlists_listing", 5000, "fresh"),
                call("/albums_listing", 5000, "fresh"),
            ]
        )

    def test_unreadable_saved_registry_falls_back_to_network(self):
        self.cache.get.side_effect = [RuntimeError("corrupt"), None]

        with self.assertLogs("test", level="WARNING"):
            fetcher = build_fetcher(self.cache, self.client)

        self.assertFalse(fetcher.registry_loaded_from_cache)
        self.assertEqual(fetcher.get_playlist_id_from_name("Mix", "playlist"), "PL1")

    def test_registry_rebuilt_from_cached_root_listings(self):
        self.cache.get.return_value = None
        listings = {
            "/playlists": {
                ".": {"playlistId": "dot"},
                "..": {"playlistId": "parent"},
                "Mix": {"playlistId": "PL1"},
                "NoId": {},
                "Broken": "not a dict",
                "Later": {"playlistId": "PL2"},
            },
            "/albums": {"Alb": {"browseId": "MPREb_1"}, "Legacy": {"id": "MPREb_2"}},
        }
        self.cache.get_directory_listing_with_attrs.side_effect = listings.get

        fetcher = build_fetcher(self.cache, self.client)

        self.assertTrue(fetcher.registry_loaded_from_cache)
        self.assertEqual(fetcher.get_playlist_id_from_name("Mix", "playlist"), "PL1")
        self.assertEqual(fetcher.get_playlist_id_from_name("Alb", "album"), "MPREb_1")
        self.assertIsNone(fetcher.get_playlist_id_from_name("NoId"))
        self.assertIsNone(fetcher.get_playlist_id_from_name("Broken"))
        self.assertEqual(fetcher.get_playlist_id_from_name("Later", "playlist"), "PL2")
        self.assertIsNone(fetcher.get_playlist_id_from_name("."))
        self.assertIsNone(fetcher.get_playlist_id_from_name(".."))
        self.assertEqual(
            fetcher.get_playlist_entry_from_path("/liked_songs"), SAVED_REGISTRY[0]
        )
        self.assertEqual(
            fetcher.get_playlist_entry_from_path("/albums/Legacy")["id"], "MPREb_2"
        )
        self.client.get_library_playlists.assert_not_called()

    def test_registry_rebuild_does_not_return_a_non_text_route_id(self):
        self.cache.get.return_value = None
        self.cache.get_directory_listing_with_attrs.side_effect = {
            "/playlists": {"Broken": {"playlistId": 12}, "Mix": {"playlistId": "PL1"}},
        }.get

        fetcher = build_fetcher(self.cache, self.client)

        self.assertIsNone(fetcher.get_playlist_id_from_name("Broken", "playlist"))
        self.assertEqual(fetcher.get_playlist_id_from_name("Mix", "playlist"), "PL1")

    def test_registry_rebuild_checks_albums_after_missing_playlists_listing(self):
        self.cache.get.return_value = None
        self.cache.get_directory_listing_with_attrs.side_effect = {
            "/albums": {"Album": {"browseId": "MPREb_1"}}
        }.get

        fetcher = build_fetcher(self.cache, self.client)

        self.assertTrue(fetcher.registry_loaded_from_cache)
        self.assertEqual(fetcher.get_playlist_id_from_name("Album", "album"), "MPREb_1")
        self.client.get_library_playlists.assert_not_called()

    def test_cached_registry_skips_invalid_entries_and_reuses_lookup_index(self):
        self.cache.get.side_effect = {
            "playlist_registry_entries": [
                *SAVED_REGISTRY,
                "bad",
                {
                    "name": "Broken",
                    "id": 12,
                    "type": "playlist",
                    "path": "/playlists/Broken",
                },
            ]
        }.get
        fetcher = build_fetcher(self.cache, self.client)

        self.assertTrue(fetcher.registry_loaded_from_cache)
        self.client.get_library_playlists.assert_not_called()

        with patch.object(
            fetcher, "_set_playlist_registry", wraps=fetcher._set_playlist_registry
        ) as rebuild:
            self.assertEqual(fetcher.get_playlist_id_from_name("Mix"), "PL1")
            self.assertIsNone(fetcher.get_playlist_entry_from_path("/playlists/Broken"))

        rebuild.assert_not_called()

    def test_initialize_registry_skips_network_when_recently_refreshed(self):
        self.cache.get.return_value = SAVED_REGISTRY
        fetcher = build_fetcher(self.cache, self.client)
        self.cache.get_refresh_metadata.return_value = (time.time(), "fresh")

        fetcher._initialize_playlist_registry()

        self.client.get_library_playlists.assert_not_called()

    def test_registry_refreshes_at_one_hour(self):
        self.cache.get.return_value = SAVED_REGISTRY
        fetcher = build_fetcher(self.cache, self.client)
        self.cache.get_refresh_metadata.return_value = (1000, "fresh")

        with patch("ytmusicfs.content_fetcher.time.time", return_value=4600):
            fetcher._initialize_playlist_registry()

        self.client.get_library_playlists.assert_called_once_with(limit=1000)

    def test_registry_keeps_lost_album_when_cache_count_looks_complete(self):
        cached_album = {
            "name": "Old",
            "id": "MPREb_Old",
            "type": "album",
            "path": "/albums/Old",
        }
        self.cache.get.return_value = [*SAVED_REGISTRY, cached_album]
        fetcher = build_fetcher(self.cache, self.client)

        fetcher.refresh_library_roots()

        self.assertEqual(
            fetcher.get_playlist_entry_from_path("/albums/Old"), cached_album
        )
        self.assertIsNone(fetcher.get_playlist_entry_from_path("/playlists/New"))

    def test_registry_retention_checks_album_paths_on_both_sides(self):
        fetcher = build_fetcher(self.cache, self.client)
        albums = [
            {
                "name": f"Record {i}",
                "id": f"MPREb_{i}",
                "type": "album",
                "path": f"/albums/Record {i}",
            }
            for i in range(5)
        ]
        self.assertFalse(fetcher._is_suspiciously_partial_registry(albums[:4], albums))
        other = {**albums[-1], "path": "/albums/New"}
        malformed = {**albums[0], "path": ""}
        mislabeled = {**albums[0], "type": "podcast"}
        self.assertTrue(
            fetcher._is_suspiciously_partial_registry(
                [*albums[1:4], other, malformed], albums
            )
        )
        self.assertTrue(
            fetcher._is_suspiciously_partial_registry(
                [*albums[1:4], other, mislabeled], albums
            )
        )
        self.assertFalse(
            fetcher._is_suspiciously_partial_registry(albums, [*albums, malformed])
        )

    def test_registry_retention_does_not_count_the_builtin_liked_songs_path(self):
        cached = [
            {
                "name": f"P{i}",
                "id": f"PL{i}",
                "type": "playlist",
                "path": f"/playlists/P{i}",
            }
            for i in range(4)
        ]
        self.cache.get.return_value = [SAVED_REGISTRY[0], *cached]
        fetcher = build_fetcher(self.cache, self.client)
        self.client.get_library_playlists.return_value = [
            {"title": entry["name"], "playlistId": entry["id"]} for entry in cached[:3]
        ] + [{"title": "New", "playlistId": "PLnew"}]

        fetcher.refresh_library_roots()

        self.cache.set.assert_not_called()
        self.assertEqual(fetcher.get_playlist_id_from_name("P3"), "PL3")

    def test_registry_accepts_four_of_five_cached_entries(self):
        playlists = [
            {
                "name": f"P{i}",
                "id": f"PL{i}",
                "type": "playlist",
                "path": f"/playlists/P{i}",
            }
            for i in range(3)
        ]
        same_name = {**playlists[0], "id": "PLduplicate"}
        self.cache.get.return_value = [SAVED_REGISTRY[0], same_name, *playlists]
        fetcher = build_fetcher(self.cache, self.client)
        self.client.get_library_playlists.return_value = [
            {"title": p["name"], "playlistId": p["id"]} for p in playlists
        ]

        fetcher.refresh_library_roots()

        self.cache.set.assert_called_once()
        self.assertEqual(fetcher.get_playlist_id_from_name("P0"), "PL0")

    def test_registry_names_reserved_playlists_and_albums_without_title(self):
        self.cache.get.return_value = None
        self.client.get_library_playlists.return_value = [
            {"title": ".", "playlistId": "PL1"}
        ]
        self.client.get_library_albums.return_value = [
            {"title": "..", "browseId": "MPREb_1"}
        ]
        fetcher = build_fetcher(self.cache, self.client)
        fetcher.processor.sanitize_filename.side_effect = lambda title: (
            "" if title in {".", ".."} else title
        )

        fetcher.refresh_library_roots()

        self.assertEqual(fetcher.get_playlist_id_from_name("playlist_PL1"), "PL1")
        self.assertEqual(fetcher.get_playlist_id_from_name("album_MPREb_1"), "MPREb_1")

    def test_initialize_registry_skips_podcast_playlist(self):
        self.cache.get.return_value = []
        self.client.get_library_playlists.return_value = [
            {"title": "Episodes", "playlistId": "SE"},
            {"title": "Mix", "playlistId": "PL1"},
        ]

        fetcher = build_fetcher(self.cache, self.client)

        self.assertIsNone(fetcher.get_playlist_id_from_name("Episodes"))
        self.assertEqual(fetcher.get_playlist_id_from_name("Mix"), "PL1")
        saved = self.cache.set.call_args.args
        self.assertEqual(saved[0], ContentFetcher.PLAYLIST_REGISTRY_CACHE_KEY)
        self.assertEqual([entry["name"] for entry in saved[1]], ["liked_songs", "Mix"])

    def test_initialize_registry_keeps_cache_when_most_paths_disappear(self):
        cached = [SAVED_REGISTRY[0]] + [
            {
                "name": f"P{i}",
                "id": f"PL{i}",
                "type": "playlist",
                "path": f"/playlists/P{i}",
            }
            for i in range(5)
        ]
        self.cache.get.return_value = cached
        fetcher = build_fetcher(self.cache, self.client)
        self.client.get_library_playlists.return_value = [
            {"title": f"Q{i}", "playlistId": f"QL{i}"} for i in range(5)
        ]

        with self.assertLogs("test", level="WARNING"):
            fetcher._initialize_playlist_registry(force_refresh=True)

        self.assertEqual(fetcher.get_playlist_id_from_name("P0"), "PL0")
        self.assertIsNone(fetcher.get_playlist_id_from_name("Q0"))
        self.cache.set.assert_not_called()

    def test_initialize_registry_accepts_small_path_churn(self):
        cached = [SAVED_REGISTRY[0]] + [
            {
                "name": f"P{i}",
                "id": f"PL{i}",
                "type": "playlist",
                "path": f"/playlists/P{i}",
            }
            for i in range(5)
        ]
        self.cache.get.return_value = cached
        fetcher = build_fetcher(self.cache, self.client)
        self.client.get_library_playlists.return_value = [
            {"title": f"P{i}", "playlistId": f"PL{i}"} for i in range(1, 5)
        ] + [{"title": "New", "playlistId": "PL9"}]

        fetcher._initialize_playlist_registry(force_refresh=True)

        self.assertEqual(fetcher.get_playlist_id_from_name("New"), "PL9")
        self.assertIsNone(fetcher.get_playlist_id_from_name("P0"))
        self.cache.set.assert_called_once()


if __name__ == "__main__":
    unittest.main()
