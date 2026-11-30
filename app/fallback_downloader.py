import asyncio
import contextlib
import logging
import os
import time
from pathlib import Path

import aiohttp

from app import config

logger = logging.getLogger("fallback_downloader")

DOWNLOAD_DIR = Path(config.FALLBACK_DOWNLOAD_DIR).resolve()

_TEXT_MARKERS = ("text/", "json", "html", "xml")

_queue: asyncio.Queue | None = None
_session: aiohttp.ClientSession | None = None
_workers: list[asyncio.Task] = []
_in_flight: set[tuple[str, str]] = set()
_failed_until: dict[tuple[str, str], float] = {}
_active = 0


class _NotMedia(Exception):
    pass


def _file_path(video_id: str, media_type: str) -> Path:
    ext = "mp4" if media_type == "video" else "mp3"
    return DOWNLOAD_DIR / f"{video_id}.{ext}"


def _already_downloaded(video_id: str, media_type: str) -> bool:
    try:
        return _file_path(video_id, media_type).stat().st_size > 0
    except OSError:
        return False


def _remove(path: Path):
    with contextlib.suppress(OSError):
        path.unlink(missing_ok=True)


def _safe(ex: Exception) -> str:
    text = f"{type(ex).__name__}: {ex}"
    if config.SHRUTI_API_KEY:
        text = text.replace(config.SHRUTI_API_KEY, "***")
    return text


def _looks_like_text(first_bytes: bytes) -> bool:
    head = first_bytes.lstrip(b"\xef\xbb\xbf \t\r\n")
    return head[:1] in (b"<", b"{", b"[")


async def _save_stream(resp: aiohttp.ClientResponse, dest: Path) -> int:
    written = 0
    with open(dest, "wb") as handle:
        async for chunk in resp.content.iter_chunked(config.CHUNK_SIZE):
            if written == 0 and _looks_like_text(chunk[:64]):
                raise _NotMedia("response body is text/JSON, not a media file")
            await asyncio.to_thread(handle.write, chunk)
            written += len(chunk)
    return written


async def _try_shruti(
    session: aiohttp.ClientSession,
    video_id: str,
    media_type: str,
    dest: Path,
    timeout_sec: int,
) -> bool:
    if not (config.SHRUTI_API_URL and config.SHRUTI_API_KEY):
        return False

    try:
        async with session.get(
            f"{config.SHRUTI_API_URL}/download",
            params={"url": video_id, "type": media_type, "api_key": config.SHRUTI_API_KEY},
            timeout=aiohttp.ClientTimeout(total=timeout_sec),
        ) as resp:
            if resp.status != 200:
                logger.warning(f"{video_id}: shruti failed (HTTP {resp.status})")
                return False

            content_type = (resp.headers.get("Content-Type") or "").lower()
            if any(marker in content_type for marker in _TEXT_MARKERS):
                logger.warning(f"{video_id}: shruti sent {content_type!r}, not a media file")
                return False

            written = await _save_stream(resp, dest)

            expected = resp.content_length
            if expected and not resp.headers.get("Content-Encoding") and written != expected:
                logger.warning(f"{video_id}: shruti file cut off ({written} of {expected} bytes)")
                return False
    except _NotMedia as ex:
        logger.warning(f"{video_id}: shruti {ex}")
        return False
    except asyncio.TimeoutError:
        logger.warning(f"{video_id}: shruti timeout")
        return False
    except OSError as ex:
        if isinstance(ex, aiohttp.ClientError):
            logger.warning(f"{video_id}: shruti failed ({_safe(ex)})")
        else:
            logger.error(f"{video_id}: fallback download could not be written to disk ({_safe(ex)})")
        return False
    except Exception as ex:
        logger.warning(f"{video_id}: shruti failed ({_safe(ex)})")
        return False

    if written < config.FALLBACK_MIN_BYTES:
        logger.warning(
            f"{video_id}: shruti file is only {written} bytes, too small to be a song, dropped"
        )
        return False
    return True


async def _download_one(video_id: str, media_type: str):
    if _already_downloaded(video_id, media_type):
        logger.info(f"{video_id}: already on disk, skipping fallback download")
        return

    key = (video_id, media_type)
    final = _file_path(video_id, media_type)
    tmp = final.with_name(f"{final.name}.part")
    timeout_sec = config.VIDEO_TIMEOUT if media_type == "video" else config.AUDIO_TIMEOUT
    started = time.monotonic()

    DOWNLOAD_DIR.mkdir(parents=True, exist_ok=True)

    ok = False
    try:
        ok = await _try_shruti(_session, video_id, media_type, tmp, timeout_sec)
        if ok:
            os.replace(tmp, final)
    finally:
        if not ok:
            _remove(tmp)

    if ok:
        size = final.stat().st_size
        logger.info(
            f"{video_id}: downloaded via shruti -> {final.name} "
            f"({size / 1024**2:.1f}MB, {time.monotonic() - started:.1f}s)"
        )
        return

    _failed_until[key] = time.monotonic() + config.FALLBACK_RETRY_COOLDOWN
    logger.warning(
        f"{video_id}: shruti failed, not retrying for {config.FALLBACK_RETRY_COOLDOWN}s"
    )


async def _worker(index: int):
    global _active
    while True:
        video_id, media_type = await _queue.get()
        _active += 1
        try:
            await _download_one(video_id, media_type)
        except Exception as ex:
            logger.error(f"{video_id}: unexpected error in fallback worker {index} ({_safe(ex)})")
        finally:
            _active -= 1
            _in_flight.discard((video_id, media_type))
            _queue.task_done()


def _prune_failed():
    now = time.monotonic()
    for key in [k for k, until in _failed_until.items() if until <= now]:
        del _failed_until[key]


def enqueue(video_id: str, video: bool):
    if _queue is None:
        raise RuntimeError("fallback downloader is not started")
    if not config.is_valid_video_id(video_id):
        raise ValueError(f"invalid video id: {video_id!r}")

    media_type = "video" if video else "audio"
    key = (video_id, media_type)

    if key in _in_flight or _already_downloaded(video_id, media_type):
        return

    until = _failed_until.get(key)
    if until is not None:
        if time.monotonic() < until:
            return
        del _failed_until[key]
    elif len(_failed_until) > 1000:
        _prune_failed()

    try:
        _queue.put_nowait(key)
    except asyncio.QueueFull:
        logger.warning(f"{video_id}: fallback queue is full ({config.FALLBACK_QUEUE_MAX}), not queued")
        return

    _in_flight.add(key)
    logger.info(f"{video_id}: queued for fallback download ({_queue.qsize()} pending)")


def _remove_stale_parts() -> int:
    removed = 0
    with os.scandir(DOWNLOAD_DIR) as it:
        for entry in it:
            if entry.name.endswith(".part") and entry.is_file(follow_symlinks=False):
                try:
                    os.unlink(entry.path)
                    removed += 1
                except OSError:
                    pass
    return removed


async def start():
    global _queue, _session
    DOWNLOAD_DIR.mkdir(parents=True, exist_ok=True)

    removed = await asyncio.to_thread(_remove_stale_parts)
    if removed:
        logger.info(f"removed {removed} unfinished fallback download(s) from the last run")

    _queue = asyncio.Queue(maxsize=config.FALLBACK_QUEUE_MAX)
    _session = aiohttp.ClientSession()
    _workers[:] = [
        asyncio.create_task(_worker(i)) for i in range(1, config.FALLBACK_WORKERS + 1)
    ]
    logger.info(f"Fallback downloader started with {len(_workers)} worker(s) (shruti only).")


async def stop():
    global _session
    for task in _workers:
        task.cancel()
    if _workers:
        await asyncio.gather(*_workers, return_exceptions=True)
    _workers.clear()
    _in_flight.clear()

    if _session is not None:
        await _session.close()
        _session = None


def stats() -> dict:
    return {
        "workers": len(_workers),
        "active": _active,
        "queued": _queue.qsize() if _queue is not None else 0,
        "recently_failed": len(_failed_until),
    }
