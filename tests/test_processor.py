from unittest.mock import Mock

import pytest

from ytmusicfs.processor import TrackProcessor


class TestTrackProcessor:
    def test_process_tracks_adds_stable_suffix_for_duplicate_filenames(self):
        processor = TrackProcessor()
        tracks = [
            {
                "title": "Same Song",
                "videoId": "video-one",
                "artists": [{"name": "Artist"}],
            },
            {
                "title": "Same Song",
                "videoId": "video-two",
                "artists": [{"name": "Artist"}],
            },
        ]

        result = processor.process_tracks(tracks)

        assert result[0]["filename"] == "Artist - Same Song [video-one].m4a"
        assert result[1]["filename"] == "Artist - Same Song [video-two].m4a"

    def test_process_tracks_does_not_suffix_unique_names_or_split_internal_dots(self):
        result = TrackProcessor().process_tracks(
            [
                {"title": "Unique", "artist": "Artist"},
                {"title": "Song.No.2", "artist": "Artist", "videoId": "a"},
                {"title": "Song.No.2", "artist": "Artist", "videoId": "b"},
            ]
        )

        assert [track["filename"] for track in result] == [
            "Artist - Unique.m4a",
            "Artist - Song.No.2 [a].m4a",
            "Artist - Song.No.2 [b].m4a",
        ]

    def test_process_tracks_uses_index_suffix_for_duplicates_without_video_id(self):
        processor = TrackProcessor()
        tracks = [
            {"title": "Song", "artist": "Artist"},
            {"title": "Song", "artist": "Artist"},
        ]

        result = processor.process_tracks(tracks)

        assert [track["filename"] for track in result] == [
            "Artist - Song [1].m4a",
            "Artist - Song [2].m4a",
        ]

    def test_process_tracks_without_filenames_returns_empty_list(self):
        processor = TrackProcessor()

        assert processor.process_tracks([{"title": "Song"}], add_filename=False) == []

    def test_process_tracks_batches_new_durations_into_cache(self):
        cache = Mock()
        cache.get_duration.return_value = None
        processor = TrackProcessor(cache_manager=cache)
        tracks = [
            {"title": "A", "videoId": "a", "duration_seconds": 61},
            {"title": "B", "videoId": "b", "duration_seconds": None},
        ]

        result = processor.process_tracks(tracks)

        cache.set_durations_batch.assert_called_once_with({"a": 61})
        assert "is_new_duration" not in result[0]
        assert result[0]["duration_formatted"] == "1:01"

    def test_process_tracks_skips_cache_write_without_new_durations(self):
        cache = Mock()
        cache.get_duration.return_value = 200
        processor = TrackProcessor(cache_manager=cache)

        result = processor.process_tracks([{"title": "A", "videoId": "a"}])

        cache.set_durations_batch.assert_not_called()
        cache.get_duration.assert_called_once_with("a")
        assert result[0]["duration_seconds"] == 200
        assert result[0]["duration_formatted"] == "3:20"

    @pytest.mark.parametrize("artist", [{}, {"uploader": None}, {"uploader": ""}])
    def test_extract_track_info_handles_missing_uploader(self, artist):
        result = TrackProcessor().extract_track_info({"title": "Song", **artist})

        assert result["artist"] == "Unknown Artist"

    def test_track_and_album_artist_defaults_handle_missing_blank_and_null_names(self):
        result = TrackProcessor().extract_track_info(
            {
                "artists": [{}, {"name": None}, {"name": ""}, {"name": "Band - Topic"}],
                "album": {"artists": [{"name": None}, {"name": "Label - Topic"}]},
            }
        )

        assert (
            result["artist"] == "Unknown Artist, Unknown Artist, Unknown Artist, Band"
        )
        assert result["album_artist"] == "Unknown Artist"

    @pytest.mark.parametrize("year", [0, -1, 1990])
    def test_extract_track_info_uses_yt_dlp_uploader_and_declared_track_number(
        self, year
    ):
        processor = TrackProcessor()
        result = processor.extract_track_info(
            {
                "title": "Recording",
                "videoId": "v",
                "uploader": "Band - Topic",
                "album": "Live",
                "trackNumber": 7,
                "index": 2,
                "genre": "Jazz",
                "year": year,
            }
        )

        assert processor.logger.name == "TrackProcessor"
        assert result["artist"] == result["album_artist"] == "Band"
        assert result["track_number"] == 7
        assert result["year"] == year
        assert result["genre"] == "Jazz"

    def test_extract_track_info_uses_position_and_fills_missing_metadata(self):
        processor = TrackProcessor()
        result = processor.extract_track_info(
            {"index": 6, "album": {"year": 1984}, "year": None}
        )

        assert result["title"] == "Unknown Title"
        assert result["artist"] == "Unknown Artist"
        assert result["genre"] == "Unknown Genre"
        assert result["year"] == 1984
        assert result["track_number"] == 6
        assert processor.extract_track_info({})["track_number"] == 0

    def test_an_explicit_zero_year_is_not_replaced_by_the_album_year(self):
        track = {"year": 0, "album": {"name": "Live", "year": 1994}}

        assert TrackProcessor().extract_track_info(track)["year"] == 0

    @pytest.mark.parametrize("char", list("/\\:*?<>|"))
    def test_sanitize_filename_replaces_each_reserved_character(self, char):
        assert TrackProcessor().sanitize_filename(f"one{char}two.m4a") == "one-two.m4a"

    def test_extract_track_info_parses_duration_text_without_cache(self):
        processor = TrackProcessor()

        result = processor.extract_track_info(
            {"title": "Song", "videoId": "v", "duration": "1:02:03"}
        )

        assert result["duration_seconds"] == 3723
        assert result["duration_formatted"] == "62:03"
        assert result["is_new_duration"] is True

    @pytest.mark.parametrize("duration", ["LIVE", "1:02:03:04", ""])
    def test_unparseable_duration_is_unknown_and_not_cached(self, duration):
        processor = TrackProcessor()

        result = processor.extract_track_info(
            {"title": "Song", "videoId": "v", "duration": duration}
        )

        assert result["duration_seconds"] is None
        assert result["duration_formatted"] == "0:00"
        assert result["is_new_duration"] is False

    def test_process_tracks_does_not_cache_unparseable_duration(self):
        cache = Mock()
        processor = TrackProcessor(cache_manager=cache)

        [track] = processor.process_tracks(
            [{"title": "Song", "artist": "Band", "duration": "LIVE"}]
        )

        assert track["duration_seconds"] is None
        assert "is_new_duration" not in track
        cache.set_durations_batch.assert_not_called()

    def test_extract_track_info_cache_miss_leaves_duration_unknown(self):
        cache = Mock()
        cache.get_duration.return_value = None
        processor = TrackProcessor(cache_manager=cache)

        result = processor.extract_track_info(
            {"title": "Song", "videoId": "v", "duration": "3:00"}
        )

        assert result["duration_seconds"] is None
        assert result["duration_formatted"] == "0:00"
        assert result["is_new_duration"] is False

    def test_extract_track_info_uses_flat_album_string_and_album_artist(self):
        processor = TrackProcessor()

        result = processor.extract_track_info(
            {
                "title": "Song",
                "artist": "Band - Topic",
                "album": "Record",
                "album_artist": "Label - Topic",
                "year": 1999,
            }
        )

        assert result["artist"] == "Band"
        assert result["album"] == "Record"
        assert result["album_artist"] == "Label"
        assert result["year"] == 1999

    def test_extract_track_info_reads_year_from_album_object(self):
        processor = TrackProcessor()

        result = processor.extract_track_info(
            {
                "title": "Song",
                "artists": [{"name": "A"}, {}],
                "album": {"name": "Record", "year": 2001, "artist": {"name": "AA"}},
            }
        )

        assert result["artist"] == "A, Unknown Artist"
        assert result["album"] == "Record"
        assert result["album_artist"] == "AA"
        assert result["year"] == 2001

    @pytest.mark.parametrize(
        ("name", "expected"),
        [
            ("  AC/DC: Live?  ", "AC-DC- Live-"),
            ("...hidden...", "hidden"),
            ("a//b", "a-b"),
        ],
    )
    def test_sanitize_filename_replaces_invalid_characters(self, name, expected):
        assert TrackProcessor().sanitize_filename(name) == expected

    @pytest.mark.parametrize(
        ("track", "expected"),
        [
            ({"duration_seconds": 125}, (125, "2:05")),
            ({"duration": "4:05"}, (245, "4:05")),
            ({"duration": "bad"}, (None, "0:00")),
            ({"duration": "1:2:3:4"}, (None, "0:00")),
            ({}, (0, "0:00")),
        ],
    )
    def test_parse_duration_handles_seconds_and_text_formats(self, track, expected):
        assert TrackProcessor().parse_duration(track) == expected

    @pytest.mark.parametrize(
        ("track", "expected"),
        [
            ({}, ("Unknown Album", "Unknown Artist")),
            ({"album": "Loose"}, ("Loose", "Unknown Artist")),
            ({"album": {"name": "X", "artists": [{"name": "Y"}]}}, ("X", "Y")),
            ({"album": {"artist": [{"name": "Z - Topic"}]}}, ("Unknown Album", "Z")),
            ({"album": {"name": "X", "artist": "Plain"}}, ("X", "Plain")),
            ({"album": {"name": "X"}}, ("X", "Unknown Artist")),
        ],
    )
    def test_extract_album_info_handles_album_shapes(self, track, expected):
        assert TrackProcessor().extract_album_info(track) == expected

    def test_extract_year_prefers_track_year(self):
        processor = TrackProcessor()

        assert processor.extract_year({"year": 2020, "album": {"year": 1990}}) == 2020
        assert not processor.extract_year({"album": "Loose"})
