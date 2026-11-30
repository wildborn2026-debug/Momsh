import asyncio
import contextlib
import logging
import os
import shutil
import time
import uuid
from pathlib import Path

from app import config

logger = logging.getLogger("local_cache")

CACHE_DIR = Path(config.LOCAL_CACHE_DIR).resolve()

_SONG_EXTS = (".mp3", ".mp4")
_LEFTOVER_EXTS = (".part", ".temp")

_PROTECT_SECONDS = 60
_MAX_EVICT_PASSES = 3

_current_bytes = 0
_recent: dict[str, float] = {}
_evict_task: asyncio.Task | None = None


def _file_path(video_id: str, video: bool) -> Path:
    if not config.is_valid_video_id(video_id):
        raise ValueError(f"invalid video id: {video_id!r}")
    return CACHE_DIR / f"{video_id}.{'mp4' if video else 'mp3'}"


def _mime_for(video: bool) -> str:
    return "video/mp4" if video else "audio/mpeg"


def _touch(name: str):
    now = time.monotonic()
    _recent[name] = now
    if len(_recent) > 5000:
        cutoff = now - _PROTECT_SECONDS
        for key in [k for k, t in _recent.items() if t < cutoff]:
            del _recent[key]


def _is_protected(name: str) -> bool:
    t = _recent.get(name)
    return t is not None and time.monotonic() - t < _PROTECT_SECONDS


async def get(video_id: str, video: bool) -> tuple[Path, str] | None:
    try:
        path = _file_path(video_id, video)
        size = path.stat().st_size
    except (ValueError, FileNotFoundError):
        return None
    except OSError as ex:
        logger.error(f"{video_id}: local cache stat failed ({ex})")
        return None

    if size <= 0:
        with contextlib.suppress(OSError):
            path.unlink()
        return None

    _touch(path.name)
    return path, _mime_for(video)


def new_part_path(video_id: str, video: bool) -> Path:
    final = _file_path(video_id, video)
    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    return final.with_name(f"{final.name}.{uuid.uuid4().hex[:8]}.part")


def discard(part_path: Path):
    try:
        part_path.unlink(missing_ok=True)
    except OSError as ex:
        logger.error(f"could not remove {part_path.name} ({ex})")


async def commit(video_id: str, video: bool, part_path: Path) -> Path:
    global _current_bytes

    try:
        final = _file_path(video_id, video)
        size = part_path.stat().st_size
        if size <= 0:
            raise ValueError("downloaded file is empty")
        try:
            old_size = final.stat().st_size
        except FileNotFoundError:
            old_size = 0
        os.replace(part_path, final)
    except Exception:
        discard(part_path)
        raise

    _current_bytes += size - old_size
    _touch(final.name)
    logger.info(
        f"{video_id}: added to local cache ({size / 1024**2:.0f}MB, "
        f"total {_current_bytes / 1024**3:.2f}GB / {config.LOCAL_CACHE_MAX_BYTES / 1024**3:.0f}GB)"
    )
    _maybe_evict()
    return final


def _maybe_evict():
    global _evict_task
    if _current_bytes < config.LOCAL_CACHE_MAX_BYTES:
        return
    if _evict_task is not None and not _evict_task.done():
        return
    _evict_task = asyncio.get_running_loop().create_task(_evict_loop())


def _evict_sync() -> tuple[int, int, int]:
    files: list[tuple[int, str]] = []
    scanned = 0
    with os.scandir(CACHE_DIR) as it:
        for entry in it:
            if not entry.name.endswith(_SONG_EXTS):
                continue
            try:
                if not entry.is_file(follow_symlinks=False):
                    continue
                size = entry.stat(follow_symlinks=False).st_size
            except OSError:
                continue
            scanned += size
            files.append((size, entry.name))

    files.sort(reverse=True)

    want = config.LOCAL_CACHE_EVICT_COUNT
    target = config.LOCAL_CACHE_TARGET_BYTES
    freed = 0
    deleted = 0

    for size, name in files:
        if deleted >= want and scanned - freed <= target:
            break
        if _is_protected(name):
            continue
        try:
            os.unlink(CACHE_DIR / name)
        except FileNotFoundError:
            freed += size
            continue
        except OSError as ex:
            logger.error(f"cache eviction: could not delete {name} ({ex})")
            continue
        freed += size
        deleted += 1

    return scanned, freed, deleted


async def _evict_once() -> tuple[int, int]:
    global _current_bytes

    before = _current_bytes
    scanned, freed, deleted = await asyncio.to_thread(_evict_sync)
    _current_bytes += (scanned - freed) - before
    return freed, deleted


async def _evict_loop():
    for _ in range(_MAX_EVICT_PASSES):
        started = time.monotonic()
        try:
            freed, deleted = await _evict_once()
        except Exception as ex:
            logger.error(f"cache eviction failed ({ex})")
            return

        logger.info(
            f"local cache full: deleted {deleted} biggest file(s), freed {freed / 1024**3:.2f}GB, "
            f"now {_current_bytes / 1024**3:.2f}GB / {config.LOCAL_CACHE_MAX_BYTES / 1024**3:.0f}GB "
            f"({time.monotonic() - started:.1f}s)"
        )

        if _current_bytes < config.LOCAL_CACHE_MAX_BYTES:
            return
        if deleted == 0:
            logger.warning("local cache is over its limit but no file could be deleted (all in use?)")
            return


def _startup_scan() -> tuple[int, int]:
    total = 0
    removed = 0
    with os.scandir(CACHE_DIR) as it:
        for entry in it:
            try:
                if not entry.is_file(follow_symlinks=False):
                    continue
                if entry.name.endswith(_LEFTOVER_EXTS):
                    os.unlink(entry.path)
                    removed += 1
                elif entry.name.endswith(_SONG_EXTS):
                    total += entry.stat(follow_symlinks=False).st_size
            except OSError as ex:
                logger.error(f"startup scan: {entry.name} ({ex})")
    return total, removed


async def start():
    global _current_bytes
    CACHE_DIR.mkdir(parents=True, exist_ok=True)

    _current_bytes, removed = await asyncio.to_thread(_startup_scan)
    logger.info(
        f"Local cache ready at {CACHE_DIR}: {_current_bytes / 1024**3:.2f}GB on disk "
        f"(limit {config.LOCAL_CACHE_MAX_BYTES / 1024**3:.0f}GB)"
        + (f", removed {removed} unfinished download(s)" if removed else "")
    )

    try:
        free = shutil.disk_usage(CACHE_DIR).free
    except OSError:
        free = None
    if free is not None and _current_bytes + free < config.LOCAL_CACHE_MAX_BYTES:
        logger.warning(
            f"Only {free / 1024**3:.0f}GB of disk is free: the disk will fill up before the cache "
            f"reaches its {config.LOCAL_CACHE_MAX_BYTES / 1024**3:.0f}GB limit. "
            "Lower LOCAL_CACHE_MAX_BYTES or free some disk space."
        )

    if _current_bytes >= config.LOCAL_CACHE_MAX_BYTES:
        await _evict_loop()


async def stop():
    if _evict_task is not None and not _evict_task.done():
        _evict_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await _evict_task


def stats() -> dict:
    return {
        "bytes": _current_bytes,
        "limit_bytes": config.LOCAL_CACHE_MAX_BYTES,
        "evicting": _evict_task is not None and not _evict_task.done(),
    }
