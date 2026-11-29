#!/usr/bin/env python3

import errno
import os
import threading
import time
from collections import deque
from concurrent.futures import Future
from concurrent.futures import TimeoutError as FutureTimeoutError
from functools import partial
from pathlib import Path
from typing import Any

import requests

from ytmusicfs.dependencies import DownloaderDependencies, FileHandlerDependencies
from ytmusicfs.downloader import Downloader
from ytmusicfs.http_utils import ensure_headers_and_cookies, http_get
from ytmusicfs.logging_utils import add_secret_redaction, redact_log_text
from ytmusicfs.models import (
    DownloadProgress,
    DownloadRequest,
    FileHandleState,
    StreamRequest,
)
from ytmusicfs.retry import RetryPolicy
from ytmusicfs.yt_dlp_utils import PREFERRED_YOUTUBE_MUSIC_AUDIO_FORMAT


class _StreamStatusError(OSError):
    """An HTTP status failure that is already expressed as a FUSE error."""


class FileHandler:
    """Handles file operations for the YouTube Music filesystem."""

    CACHE_START_BYTES = 512 * 1024
    PROBE_EOF_OFFSET = 1024 * 1024
    PROBE_TAIL_BYTES = 512 * 1024
    STREAM_INFO_TTL = 60 * 60
    STREAM_TIMEOUT_SECONDS = 30
    STREAM_BUFFER_SIZE = 64 * 1024
    # Remote reads fetch ahead of the player and grow while playback stays
    # sequential, so most FUSE reads are served from memory instead of HTTP.
    READAHEAD_INITIAL_BYTES = 256 * 1024
    READAHEAD_MAX_BYTES = 2 * 1024 * 1024
    RANGE_CACHE_DIR = "ranges"
    UNAVAILABLE_ERRORS = (
        "Video unavailable",
        "This video is not available",
    )

    def __init__(self, dependencies: FileHandlerDependencies) -> None:
        self.cache_dir = dependencies.cache_dir
        self.browser = dependencies.browser
        self.cache = dependencies.cache
        self.logger = add_secret_redaction(dependencies.logger)
        self.update_file_size_callback = dependencies.update_file_size
        self.record_stat_callback = dependencies.record_stat
        self.get_file_size_callback = dependencies.get_file_size
        self.thread_manager = dependencies.thread_manager
        self.yt_dlp_utils = dependencies.yt_dlp
        self.on_stream_unavailable = dependencies.on_stream_unavailable

        self.open_files: dict[int, FileHandleState] = {}
        self.next_fh = 1
        self.path_to_fh: dict[str, int] = {}
        self.file_handle_lock = dependencies.thread_manager.create_lock()
        self.logger.debug("Using ThreadManager for lock creation in FileHandler")
        self.futures: dict[str, Future[Any]] = {}
        self.futures_lock = threading.Lock()
        self.stream_info_cache: dict[str, dict[str, Any]] = {}
        self.recent_handles: deque[dict[str, Any]] = deque(maxlen=100)
        self.range_index: dict[Path, list[tuple[int, int, Path]]] = {}
        self.range_index_lock = threading.Lock()

        self.downloader = Downloader(
            DownloaderDependencies(
                thread_manager=dependencies.thread_manager,
                cache_dir=dependencies.cache_dir,
                logger=dependencies.logger,
                update_file_size=dependencies.update_file_size,
            )
        )

    @staticmethod
    def _has_sapisid(cookies: dict[str, str] | None) -> bool:
        if not cookies:
            return False
        return any(
            key in cookies for key in ("SAPISID", "__Secure-3PAPISID", "__Secure-3PSID")
        )

    @staticmethod
    def _summarize_auth(
        headers: dict[str, str] | None,
        cookies: dict[str, str] | None,
    ) -> tuple[str, bool, list[str]]:
        preview = headers.get("Authorization") if headers else None
        if preview:
            if preview.startswith("SAPISIDHASH"):
                label = "SAPISIDHASH"
            else:
                label = preview.partition(" ")[0]
        else:
            label = "none"

        cookie_keys = sorted(cookies.keys()) if cookies else []
        sapisid_present = FileHandler._has_sapisid(cookies)
        return label, sapisid_present, cookie_keys

    def open(self, path: str, video_id: str) -> int:
        """Open a file and return a file handle.

        Args:
            path: The file path
            video_id: YouTube video ID for the file

        Returns:
            File handle
        """
        self.logger.debug(f"Opening {path} with video_id {video_id}")

        cache_path = self.cache_dir / "audio" / f"{video_id}.m4a"
        cache_path.parent.mkdir(parents=True, exist_ok=True)
        cached_audio_format = self._cached_audio_format(video_id)
        cached_audio = cached_audio_format is not None

        unavailable = self.cache.get_unavailable_track(video_id)
        if unavailable and not cached_audio:
            reason = unavailable.get("reason", "Track unavailable")
            raise OSError(errno.ENOENT, reason)

        with self.file_handle_lock:
            fh = self.next_fh
            self.next_fh += 1
            self.open_files[fh] = {
                "cache_path": str(cache_path),
                "video_id": video_id,
                "stream_url": "cached" if cached_audio else None,
                "format_id": cached_audio_format,
                "headers": None,
                "cookies": None,
                "status": "ready",
                "error": None,
                "path": path,
                "bytes_read": 0,
                "cache_started": False,
                "stream_extracted": False,
                "read_calls": 0,
                "requested_bytes": 0,
                "read_ranges": [],
                "opened_at": time.time(),
                "initialized_event": threading.Event(),
            }
            self.open_files[fh]["initialized_event"].set()
            self.path_to_fh[path] = fh

        return fh

    def _stream_content(self, request: StreamRequest) -> bytes:
        """Read one byte range from a remote audio stream."""
        header_source = dict(request.headers) if request.headers else {}
        base_headers, cookies = ensure_headers_and_cookies(
            header_source, request.cookies
        )

        for attempt in RetryPolicy(request.retries, exponential=True):
            try:
                return self._request_stream_range(request, base_headers, cookies)
            except requests.exceptions.RequestException as error:
                self.logger.warning(
                    "Stream attempt %d failed: %s", attempt.number, error
                )
                if attempt.is_last:
                    raise OSError(
                        errno.EIO,
                        f"Failed to stream after {request.retries} attempts: {error}",
                    ) from error
                time.sleep(attempt.delay)
            except _StreamStatusError:
                raise
            except Exception as error:
                self.logger.error("Unexpected streaming error: %s", error)
                raise OSError(errno.EIO, f"Streaming error: {error!s}") from error
        raise OSError(errno.EIO, "Failed to stream content after all retries")

    def _request_stream_range(
        self,
        request: StreamRequest,
        base_headers: dict[str, str],
        cookies: dict[str, str] | None,
    ) -> bytes:
        end_byte = request.offset + request.size - 1
        headers = {**base_headers, "Range": f"bytes={request.offset}-{end_byte}"}
        self.logger.debug("Streaming with range: %d-%d", request.offset, end_byte)
        with http_get(
            request.url,
            headers=headers,
            cookies=cookies,
            stream=True,
            timeout=self.STREAM_TIMEOUT_SECONDS,
        ) as response:
            if response.status_code == 416:
                self._record_stat("range_416_eof")
                self.logger.debug(
                    "Stream range past EOF for %s at offset %d",
                    request.path or request.url,
                    request.offset,
                )
                return b""
            if response.status_code not in (200, 206):
                raise _StreamStatusError(
                    errno.EIO, f"Stream failed: HTTP {response.status_code}"
                )
            if request.path:
                self._update_size_from_response(request.path, response, request.offset)
            return self._read_response_bytes(
                response, request.size, self.STREAM_BUFFER_SIZE
            )

    @staticmethod
    def _read_response_bytes(
        response: requests.Response, size: int, buffer_size: int
    ) -> bytes:
        data = bytearray()
        for chunk in response.iter_content(chunk_size=buffer_size):
            data.extend(chunk)
            if len(data) >= size:
                break
        return bytes(data[:size])

    def read(self, path: str, size: int, offset: int, fh: int) -> bytes:
        """Read from local caches before opening a remote stream."""
        file_info = self._get_file_info(fh)
        self._record_read_request(file_info, size, offset)
        self._raise_stored_error(file_info)

        buffered = self._read_from_readahead(file_info, offset, size)
        if buffered is not None:
            return buffered

        cached_data = self._read_local_audio(file_info, offset, size)
        if cached_data is not None:
            return cached_data

        range_data = self._read_cached_range(path, file_info, offset, size)
        if range_data is not None:
            self._record_stat("range_cache_hits")
            return range_data

        if not file_info.get("stream_url") or file_info["stream_url"] == "cached":
            if self._is_uncached_probe_read(path, offset):
                self._record_stat("probe_eof_skips")
                self.logger.debug(
                    "Skipping high-offset probe for %s at offset %s",
                    file_info["video_id"],
                    offset,
                )
                return b""
            self._ensure_stream_ready(path, file_info)

        return self._read_remote(path, file_info, offset, size)

    def _get_file_info(self, fh: int) -> FileHandleState:
        try:
            return self.open_files[fh]
        except KeyError as exc:
            raise OSError(errno.EBADF, "Bad file descriptor") from exc

    def _raise_stored_error(self, file_info: FileHandleState) -> None:
        if file_info.get("status") != "error":
            return
        error_msg = file_info.get("error") or "Unknown error"
        raise OSError(self._stream_error_errno(error_msg), error_msg)

    @staticmethod
    def _read_file(cache_path: Path, offset: int, size: int) -> bytes:
        with cache_path.open("rb") as audio_file:
            audio_file.seek(offset)
            return audio_file.read(size)

    @staticmethod
    def _read_from_readahead(
        file_info: FileHandleState, offset: int, size: int
    ) -> bytes | None:
        buffer = file_info.get("readahead")
        if not buffer:
            return None
        start, data, at_eof = buffer
        end = start + len(data)
        if offset < start or (offset + size > end and not (at_eof and offset <= end)):
            return None
        return data[offset - start : offset - start + size]

    def _read_complete_local_audio(
        self, file_info: FileHandleState, cache_path: Path, offset: int, size: int
    ) -> bytes:
        """Serve fully cached audio from one descriptor kept for the handle."""
        with self.file_handle_lock:
            fd = file_info.get("local_fd")
            if fd is None:
                fd = os.open(cache_path, os.O_RDONLY)
                file_info["local_fd"] = fd
                file_info["stream_url"] = "cached"
        return os.pread(fd, size, offset)

    def _read_local_audio(
        self, file_info: FileHandleState, offset: int, size: int
    ) -> bytes | None:
        cache_path = Path(file_info["cache_path"])
        if file_info.get("local_fd") is not None:
            return self._read_complete_local_audio(file_info, cache_path, offset, size)

        video_id = file_info["video_id"]
        if not cache_path.exists():
            return None

        if self._check_cached_audio(video_id):
            return self._read_complete_local_audio(file_info, cache_path, offset, size)

        cached_data = self._read_available_audio_cache(
            cache_path, video_id, file_info.get("format_id"), offset, size
        )
        if cached_data is not None:
            self._record_stat("progressive_cache_hits")
            return cached_data

        progress = self.downloader.get_progress(video_id)
        if self._download_has_range(progress, offset, size):
            return self._read_file(cache_path, offset, size)
        return None

    @staticmethod
    def _download_has_range(
        progress: DownloadProgress | None, offset: int, size: int
    ) -> bool:
        if not progress:
            return False
        return progress.get("status") == "complete" or (
            progress.get("status") == "downloading"
            and progress.get("progress", 0) >= offset + size
        )

    def _ensure_stream_ready(self, path: str, file_info: FileHandleState) -> None:
        video_id = file_info["video_id"]
        unavailable = self.cache.get_unavailable_track(video_id)
        if unavailable:
            self._record_stat("unavailable_cache_hits")
            raise OSError(errno.ENOENT, unavailable.get("reason", "Track unavailable"))

        if self._use_cached_stream_info(file_info):
            self._record_stat("stream_info_cache_hits")
            return

        self.logger.debug("Fetching stream URL on-demand for %s", video_id)
        try:
            self._extract_and_apply_stream(video_id, file_info)
        except Exception as error:
            self._recover_stream_failure(path, file_info, video_id, error)

    def _extract_and_apply_stream(
        self, video_id: str, file_info: FileHandleState
    ) -> None:
        result = self._get_stream_info(video_id)
        file_info["stream_extracted"] = True
        if result.get("status") == "error":
            error_msg = result.get("error", "Stream extraction failed")
            raise OSError(self._stream_error_errno(error_msg), error_msg)

        self._apply_stream_info(file_info, result)
        self._cache_stream_info(video_id, file_info)
        duration = result.get("duration")
        if isinstance(duration, int):
            self.logger.debug("Got duration for %s: %ss", video_id, duration)
            self.cache.set_durations_batch({video_id: duration})

    def _recover_stream_failure(
        self,
        path: str,
        file_info: FileHandleState,
        video_id: str,
        error: Exception,
    ) -> None:
        error_msg = self._error_message(error)
        error_code = (
            error.errno
            if isinstance(error, OSError) and error.errno
            else self._stream_error_errno(error_msg)
        )

        if error_code == errno.ENOENT:
            self._mark_unavailable_if_needed(video_id, path, error_msg)
            self.logger.warning("Stream unavailable for %s: %s", video_id, error_msg)
            try:
                if self._attempt_auto_repair(path, file_info, video_id):
                    return
            except Exception as retry_error:
                error = retry_error
                error_msg = self._error_message(retry_error)
                error_code = self._stream_error_errno(error_msg)
                self.logger.warning(
                    "Auto-repair retry failed for %s: %s", path, error_msg
                )
        else:
            self.logger.error(
                "Error getting stream URL for %s: %s", video_id, error_msg
            )

        with self.file_handle_lock:
            file_info["status"] = "error"
            file_info["error"] = error_msg
        if not isinstance(error, FutureTimeoutError):
            with self.futures_lock:
                self.futures.pop(video_id, None)
        raise OSError(error_code, error_msg) from error

    def _attempt_auto_repair(
        self, path: str, file_info: FileHandleState, old_video_id: str
    ) -> bool:
        if not self.on_stream_unavailable:
            return False
        new_video_id = self.on_stream_unavailable(old_video_id, path)
        if not new_video_id or new_video_id == old_video_id:
            return False

        self.logger.info(
            "Auto-repair retrying %s with new video_id %s", path, new_video_id
        )
        with self.file_handle_lock:
            file_info["video_id"] = new_video_id
            file_info["cache_path"] = str(
                self.cache_dir / "audio" / f"{new_video_id}.m4a"
            )
            file_info["stream_url"] = None
            file_info["status"] = "ready"
            file_info["error"] = None
        with self.futures_lock:
            self.futures.pop(old_video_id, None)
        self._extract_and_apply_stream(new_video_id, file_info)
        return True

    def _read_remote(
        self, path: str, file_info: FileHandleState, offset: int, size: int
    ) -> bytes:
        video_id = file_info["video_id"]
        stream_url = file_info.get("stream_url")
        if not stream_url or stream_url == "cached":
            raise OSError(errno.EIO, "Stream URL unavailable")

        self.logger.debug("Streaming from URL for %s at offset %s", video_id, offset)
        fetch_size = self._next_readahead_size(file_info, offset, size)
        data = self._stream_content(
            StreamRequest(
                url=stream_url,
                offset=offset,
                size=fetch_size,
                path=path,
                headers=file_info.get("headers"),
                cookies=file_info.get("cookies"),
            )
        )
        file_info["readahead"] = (offset, data, len(data) < fetch_size)
        self._cache_range(file_info, offset, data)
        self._write_progressive_audio_cache(file_info, offset, data)
        self._maybe_start_cache_download(path, file_info, len(data))
        return data[:size]

    def _next_readahead_size(
        self, file_info: FileHandleState, offset: int, size: int
    ) -> int:
        """Grow the fetch window on sequential reads and reset it after a seek."""
        previous = file_info.get("readahead")
        sequential = bool(previous and previous[0] + len(previous[1]) == offset)
        window = file_info.get("readahead_size", 0)
        window = (
            min(window * 2, self.READAHEAD_MAX_BYTES)
            if sequential and window
            else self.READAHEAD_INITIAL_BYTES
        )
        file_info["readahead_size"] = window
        return max(size, window)

    def _maybe_start_cache_download(
        self, path: str, file_info: FileHandleState, bytes_read: int
    ) -> None:
        if bytes_read <= 0 or file_info.get("stream_url") == "cached":
            return

        file_info["bytes_read"] = file_info.get("bytes_read", 0) + bytes_read
        if file_info.get("cache_started"):
            return
        if file_info["bytes_read"] < self.CACHE_START_BYTES:
            return

        video_id = file_info["video_id"]
        format_id = file_info.get("format_id")
        stream_url = file_info.get("stream_url")
        if (
            not isinstance(format_id, str)
            or not format_id
            or not isinstance(stream_url, str)
        ):
            return
        self.downloader.download_file(
            DownloadRequest(
                video_id=video_id,
                stream_url=stream_url,
                path=path,
                format_id=format_id,
                headers=file_info.get("headers"),
                cookies=file_info.get("cookies"),
            )
        )
        file_info["cache_started"] = True
        self._record_stat("background_downloads")

    def precache(self, path: str, video_id: str) -> bool:
        """Fetch stream info and download audio without opening a FUSE handle."""
        if self._check_cached_audio(video_id):
            return True
        if self.cache.is_track_unavailable(video_id):
            return False

        file_info: FileHandleState = {"video_id": video_id}
        if not self._use_cached_stream_info(file_info):
            result = self._get_stream_info(video_id)
            if result["status"] == "error":
                error_msg = result["error"]
                self._mark_unavailable_if_needed(video_id, path, error_msg)
                return False
            self._apply_stream_info(file_info, result)
            self._cache_stream_info(video_id, file_info)

        format_id = file_info.get("format_id")
        stream_url = file_info.get("stream_url")
        if not isinstance(format_id, str) or not isinstance(stream_url, str):
            return False

        self.downloader.download_file_now(
            DownloadRequest(
                video_id=video_id,
                stream_url=stream_url,
                path=path,
                format_id=format_id,
                headers=file_info.get("headers"),
                cookies=file_info.get("cookies"),
            )
        )
        return True

    def _get_stream_info(self, video_id: str) -> dict[str, Any]:
        # Reads of one track share a single extraction. Looking up, starting and
        # removing it each happen under the lock, so two reads cannot both start
        # one or both remove it. The lock is never held while waiting.
        with self.futures_lock:
            future = self.futures.get(video_id)
            started = future is None
            if future is None:
                future = self.yt_dlp_utils.extract_stream_url_async(
                    video_id, self.browser
                )
                self.futures[video_id] = future
        if started:
            self._record_stat("stream_extractions")

        result = future.result(timeout=30)
        with self.futures_lock:
            if self.futures.get(video_id) is future:
                del self.futures[video_id]
        if not isinstance(result, dict):
            raise OSError(errno.EIO, "Invalid stream extraction result")
        return result

    def _apply_stream_info(
        self, file_info: FileHandleState, result: dict[str, Any]
    ) -> None:
        video_id = file_info["video_id"]
        format_id = result.get("format_id")
        if format_id != PREFERRED_YOUTUBE_MUSIC_AUDIO_FORMAT:
            self.logger.warning(
                "yt-dlp returned non-preferred format %s for %s (expected %s)",
                format_id,
                video_id,
                PREFERRED_YOUTUBE_MUSIC_AUDIO_FORMAT,
            )
        if (
            file_info.get("format_id") == PREFERRED_YOUTUBE_MUSIC_AUDIO_FORMAT
            and format_id != PREFERRED_YOUTUBE_MUSIC_AUDIO_FORMAT
        ):
            raise OSError(
                errno.EIO,
                f"Refusing fallback format {format_id} after cached preferred ranges",
            )
        stream_url = result.get("stream_url")
        if not isinstance(stream_url, str):
            raise OSError(errno.EIO, "Stream URL unavailable")
        self.logger.debug(
            "yt-dlp stream url for %s: %s...",
            video_id,
            redact_log_text(stream_url)[:60],
        )

        raw_headers = dict(result.get("http_headers") or {})
        if raw_headers:
            self.logger.debug("yt-dlp headers for %s: %s", video_id, list(raw_headers))
        if "Cookie" in raw_headers or "cookie" in raw_headers:
            cookie_header = raw_headers.get("Cookie") or raw_headers.get("cookie")
            self.logger.debug(
                "yt-dlp cookie header for %s: %s",
                video_id,
                "present" if cookie_header else "empty",
            )

        auth_headers, cookies = ensure_headers_and_cookies(
            raw_headers, self._normalize_cookies(result.get("cookies"))
        )
        auth_header_label, sapisid_present, cookie_keys = self._summarize_auth(
            auth_headers, cookies
        )
        self.logger.debug(
            "Prepared auth for %s: header=%s sapisid=%s cookies=%s",
            video_id,
            auth_header_label,
            sapisid_present,
            cookie_keys[:10],
        )
        with self.file_handle_lock:
            file_info["stream_url"] = stream_url
            file_info["format_id"] = format_id
            file_info["headers"] = auth_headers
            file_info["cookies"] = cookies

    @staticmethod
    def _normalize_cookies(cookies: Any) -> dict[str, str] | None:
        if isinstance(cookies, dict):
            return dict(cookies)
        if not isinstance(cookies, (list, tuple)):
            return None

        candidate: dict[str, str] = {}
        for item in cookies:
            if hasattr(item, "name") and hasattr(item, "value"):
                candidate[str(item.name)] = str(item.value)
            elif isinstance(item, dict):
                name = item.get("name") or item.get("key")
                value = item.get("value")
                if name and value is not None:
                    candidate[str(name)] = str(value)
        return candidate or None

    def _cache_stream_info(self, video_id: str, file_info: FileHandleState) -> None:
        self.stream_info_cache[video_id] = {
            "time": time.time(),
            "stream_url": file_info["stream_url"],
            "headers": file_info.get("headers"),
            "cookies": file_info.get("cookies"),
            "format_id": file_info.get("format_id"),
        }

    def _use_cached_stream_info(self, file_info: FileHandleState) -> bool:
        video_id = file_info["video_id"]
        cached = self.stream_info_cache.get(video_id)
        if not cached:
            return False
        if time.time() - cached["time"] > self.STREAM_INFO_TTL:
            self.stream_info_cache.pop(video_id, None)
            return False

        with self.file_handle_lock:
            file_info["stream_url"] = cached["stream_url"]
            file_info["headers"] = cached.get("headers")
            file_info["cookies"] = cached.get("cookies")
            file_info["format_id"] = cached.get("format_id")
        return True

    @classmethod
    def _stream_error_errno(cls, error_msg: str) -> int:
        if any(marker in error_msg for marker in cls.UNAVAILABLE_ERRORS):
            return errno.ENOENT
        return errno.EIO

    def _mark_unavailable_if_needed(
        self, video_id: str, path: str, error_msg: str
    ) -> None:
        if self._stream_error_errno(error_msg) != errno.ENOENT:
            return
        self.cache.mark_unavailable_track(video_id, path, error_msg)

    @staticmethod
    def _error_message(error: Exception) -> str:
        if isinstance(error, OSError) and error.strerror:
            return str(error.strerror)
        return str(error) or error.__class__.__name__

    def _record_stat(self, name: str) -> None:
        if self.record_stat_callback:
            self.record_stat_callback(name)

    def _range_cache_dir(self, video_id: str, format_id: str) -> Path:
        return self.cache_dir / self.RANGE_CACHE_DIR / format_id / video_id

    def _read_cached_range(
        self, fuse_path: str, file_info: FileHandleState, offset: int, size: int
    ) -> bytes | None:
        if size <= 0:
            return b""

        format_id = file_info.get("format_id") or PREFERRED_YOUTUBE_MUSIC_AUDIO_FORMAT
        range_dir = self._range_cache_dir(file_info["video_id"], format_id)
        ranges = self._cached_ranges(range_dir)
        if not ranges:
            return None

        requested_end = offset + size
        known_size = (
            self.get_file_size_callback(fuse_path)
            if self.get_file_size_callback
            else None
        )
        for start, end, path in ranges:
            cached_to_eof = bool(known_size and end == known_size)
            if start > offset or (end < requested_end and not cached_to_eof):
                continue
            try:
                with path.open("rb") as cached:
                    cached.seek(offset - start)
                    data = cached.read(size)
            except OSError:
                # The cache was cleared underneath us; rescan on the next read.
                with self.range_index_lock:
                    self.range_index.pop(range_dir, None)
                return None
            if len(data) == size:
                file_info["format_id"] = format_id
                return data

            if known_size and end == known_size and offset + len(data) == known_size:
                file_info["format_id"] = format_id
                return data
        return None

    def _cached_ranges(self, range_dir: Path) -> list[tuple[int, int, Path]]:
        """Return parsed range parts, scanning the directory once per handler."""
        with self.range_index_lock:
            ranges = self.range_index.get(range_dir)
            if ranges is not None:
                return list(ranges)
        ranges = []
        for path in range_dir.glob("*.part"):
            try:
                start_text, end_text = path.stem.split("-", 1)
                start, end = int(start_text), int(end_text)
            except ValueError:
                continue
            if start < end:
                ranges.append((start, end, path))
        with self.range_index_lock:
            self.range_index[range_dir] = ranges
        return list(ranges)

    @staticmethod
    def _read_available_audio_cache(
        cache_path: Path, video_id: str, format_id: Any, offset: int, size: int
    ) -> bytes | None:
        if size <= 0:
            return b""
        status_path = cache_path.with_name(f"{video_id}.status")
        status = FileHandler._read_cache_status(status_path)
        if status is None or not FileHandler._cache_status_matches(status, format_id):
            return None
        try:
            cache_size = cache_path.stat().st_size
        except OSError:
            return None
        if offset + size > cache_size:
            return None
        with cache_path.open("rb") as cached:
            cached.seek(offset)
            return cached.read(size)

    @staticmethod
    def _read_cache_status(status_path: Path) -> str | None:
        try:
            return status_path.read_text() if status_path.exists() else ""
        except OSError:
            return None

    @staticmethod
    def _cache_status_matches(status: str, format_id: Any) -> bool:
        if status == "failed" or status.startswith("failed:"):
            return False
        if status == "interrupted":
            # Written before the format was recorded: whose bytes are these?
            return False
        for prefix in ("partial:", "interrupted:"):
            if status.startswith(prefix):
                return bool(status.removeprefix(prefix) == format_id)
        return True

    def _write_progressive_audio_cache(
        self, file_info: FileHandleState, offset: int, data: bytes
    ) -> None:
        if not data:
            return
        if file_info.get("cache_started"):
            return
        format_id = file_info.get("format_id")
        if not isinstance(format_id, str) or not format_id:
            return

        self.downloader.run_unless_downloading(
            file_info["video_id"],
            partial(
                self._append_to_audio_cache,
                Path(file_info["cache_path"]),
                format_id,
                offset,
                data,
            ),
        )

    def _append_to_audio_cache(
        self, cache_path: Path, format_id: str, offset: int, data: bytes
    ) -> None:
        """Append the part of data past the end of a file this handle may extend."""
        status_path = cache_path.with_suffix(".status")
        cache_path.parent.mkdir(parents=True, exist_ok=True)
        try:
            # Only a new file or this format's own partial file belongs to a handle.
            if self._read_cache_status(status_path) not in ("", f"partial:{format_id}"):
                return
            current_size = cache_path.stat().st_size if cache_path.exists() else 0
            if offset > current_size:
                return
            if offset + len(data) <= current_size:
                return
            with cache_path.open("ab") as cached:
                cached.write(data[current_size - offset :])
            status_path.write_text(f"partial:{format_id}")
            self._record_stat("progressive_cache_writes")
        except OSError as exc:
            self.logger.debug(
                "Progressive cache write failed for %s: %s", cache_path, exc
            )

    def _cache_range(
        self, file_info: FileHandleState, offset: int, data: bytes
    ) -> None:
        format_id = file_info.get("format_id")
        if not data or not isinstance(format_id, str) or not format_id:
            return

        range_dir = self._range_cache_dir(file_info["video_id"], format_id)
        end = offset + len(data)
        path = range_dir / f"{offset}-{end}.part"
        # Written beside the part and renamed into place, so a failed write
        # never leaves a part that claims bytes it does not hold.
        pending = path.with_suffix(f".{threading.get_ident()}.tmp")
        try:
            range_dir.mkdir(parents=True, exist_ok=True)
            if path.exists():
                return
            pending.write_bytes(data)
            pending.replace(path)
        except OSError as exc:
            # The range cache only speeds up later reads; the bytes are fetched.
            self.logger.warning("Range cache write failed for %s: %s", path, exc)
            pending.unlink(missing_ok=True)
            return
        with self.range_index_lock:
            ranges = self.range_index.get(range_dir)
            if ranges is not None:
                ranges.append((offset, end, path))
        self._record_stat("range_cache_writes")

    @staticmethod
    def _record_read_request(
        file_info: FileHandleState, size: int, offset: int
    ) -> None:
        file_info["read_calls"] = file_info.get("read_calls", 0) + 1
        file_info["requested_bytes"] = file_info.get("requested_bytes", 0) + size
        ranges = file_info.setdefault("read_ranges", [])
        if len(ranges) < 12:
            ranges.append([offset, size])

    def get_recent_handles(self) -> list[dict[str, Any]]:
        with self.file_handle_lock:
            return list(self.recent_handles)

    def _is_uncached_probe_read(self, path: str, offset: int) -> bool:
        if offset < self.PROBE_EOF_OFFSET or not self.get_file_size_callback:
            return False

        advertised_size = self.get_file_size_callback(path)
        if not advertised_size or advertised_size <= self.PROBE_EOF_OFFSET:
            return False

        return offset >= advertised_size - self.PROBE_TAIL_BYTES

    def _update_size_from_response(
        self, path: str, response: requests.Response, offset: int
    ) -> None:
        total = self._content_range_total(response.headers.get("Content-Range"))
        if total is None and offset == 0 and response.status_code == 200:
            content_length = response.headers.get("Content-Length")
            if content_length and content_length.isdigit():
                total = int(content_length)
        if total and total > 0:
            self.update_file_size_callback(path, total)

    @staticmethod
    def _content_range_total(value: str | None) -> int | None:
        if not value or "/" not in value:
            return None
        total = value.rsplit("/", 1)[1]
        if total == "*" or not total.isdigit():
            return None
        return int(total)

    def release(self, path: str, fh: int) -> int:
        """Release (close) a file handle but allow downloads to continue.

        Args:
            path: The file path
            fh: File handle

        Returns:
            0 on success
        """
        self.logger.debug(f"Releasing file handle {fh} for {path}")
        with self.file_handle_lock:
            if fh not in self.open_files:
                return 0

            # Downloads outlive playback handles so future opens can use the cache.

            self.recent_handles.append(
                {
                    "path": path,
                    "video_id": self.open_files[fh]["video_id"],
                    "read_calls": self.open_files[fh].get("read_calls", 0),
                    "requested_bytes": self.open_files[fh].get("requested_bytes", 0),
                    "read_ranges": self.open_files[fh].get("read_ranges", []),
                    "bytes_read": self.open_files[fh].get("bytes_read", 0),
                    "stream_extracted": self.open_files[fh].get(
                        "stream_extracted", False
                    ),
                    "format_id": self.open_files[fh].get("format_id"),
                    "cache_started": self.open_files[fh].get("cache_started", False),
                    "open_ms": int(
                        (
                            time.time()
                            - self.open_files[fh].get("opened_at", time.time())
                        )
                        * 1000
                    ),
                }
            )

            local_fd = self.open_files[fh].get("local_fd")
            if local_fd is not None:
                os.close(local_fd)
            del self.open_files[fh]

            if path in self.path_to_fh and self.path_to_fh[path] == fh:
                del self.path_to_fh[path]

        return 0

    def _check_cached_audio(self, video_id: str) -> bool:
        return self._cached_audio_format(video_id) is not None

    def _cached_audio_format(self, video_id: str) -> str | None:
        """Check if an audio file is already cached completely.

        Args:
            video_id: YouTube video ID

        Returns:
            Cached format ID if file is cached completely, None otherwise.
        """
        audio_dir = Path(self.cache_dir) / "audio"
        cache_path = audio_dir / f"{video_id}.m4a"
        status_path = audio_dir / f"{video_id}.status"

        if status_path.exists():
            try:
                with open(status_path) as f:
                    status = f.read().strip()
                prefix = "complete:"
                if status.startswith(prefix) and cache_path.exists():
                    format_id = status.removeprefix(prefix)
                    self.logger.debug(
                        "Found complete cached audio for %s format %s",
                        video_id,
                        format_id,
                    )
                    return format_id
            except Exception as e:
                self.logger.debug(f"Error reading status file for {video_id}: {e}")

        return None
