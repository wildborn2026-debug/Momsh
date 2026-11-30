import asyncio
import logging
import time
from pathlib import Path

from app import config, database, fallback_downloader, local_cache, userbot_pool

logger = logging.getLogger("song_service")


class InvalidVideoId(Exception):
    pass


class SongNotCached(Exception):
    pass


class SongFetchFailed(Exception):
    pass


_inflight: dict[tuple[str, bool], asyncio.Task] = {}


def _kind(video: bool) -> str:
    return "video" if video else "audio"


def _queue_fallback(video_id: str, video: bool) -> str:
    try:
        fallback_downloader.enqueue(video_id, video)
        return "queued for fallback download"
    except Exception as ex:
        logger.error(f"{video_id}: fallback enqueue failed ({ex})")
        return "fallback enqueue FAILED"


def _consume_result(task: asyncio.Task):
    if not task.cancelled():
        task.exception()


async def _fetch_uncached(video_id: str, video: bool) -> tuple[Path, str]:
    field = "v" if video else "a"
    started = time.monotonic()

    try:
        doc = await database.get_song(video_id)
    except Exception as ex:
        logger.error(f"{video_id}: database lookup failed ({type(ex).__name__}: {ex})")
        raise SongFetchFailed(video_id) from ex

    raw_msg_id = doc.get(field) if doc else None
    if not raw_msg_id:
        note = _queue_fallback(video_id, video)
        logger.info(
            f"{video_id}: not cached ({_kind(video)}), {note} ({time.monotonic() - started:.2f}s)"
        )
        raise SongNotCached(video_id)

    try:
        msg_id = int(raw_msg_id)
    except (TypeError, ValueError):
        note = _queue_fallback(video_id, video)
        logger.error(f"{video_id}: bad {field!r} value in database ({raw_msg_id!r}), {note}")
        raise SongNotCached(video_id) from None

    try:
        part = local_cache.new_part_path(video_id, video)
    except OSError as ex:
        logger.error(f"{video_id}: cannot prepare local cache file ({ex})")
        raise SongFetchFailed(video_id) from ex

    try:
        size = await userbot_pool.download_from_channel(msg_id, part)
        await local_cache.commit(video_id, video, part)
    except userbot_pool.MediaNotFound as ex:
        note = _queue_fallback(video_id, video)
        logger.warning(f"{video_id}: msg_id={msg_id} is gone from the channel ({ex}), {note}")
        raise SongNotCached(video_id) from ex
    except userbot_pool.AllAccountsUnavailable as ex:
        logger.error(
            f"{video_id}: no Telegram account could fetch msg_id={msg_id} "
            f"({time.monotonic() - started:.2f}s)"
        )
        raise SongFetchFailed(video_id) from ex
    except userbot_pool.DiskError as ex:
        logger.error(f"{video_id}: DISK ERROR while saving msg_id={msg_id} ({ex})")
        raise SongFetchFailed(video_id) from ex
    except Exception as ex:
        logger.error(
            f"{video_id}: fetch error for msg_id={msg_id} ({type(ex).__name__}: {ex}) "
            f"({time.monotonic() - started:.2f}s)"
        )
        raise SongFetchFailed(video_id) from ex
    finally:
        local_cache.discard(part)

    result = await local_cache.get(video_id, video)
    if result is None:
        logger.error(f"{video_id}: file vanished right after it was saved to the local cache")
        raise SongFetchFailed(video_id)

    logger.info(
        f"{video_id}: fetched from channel (msg_id={msg_id}, {size / 1024**2:.0f}MB) "
        f"({time.monotonic() - started:.2f}s)"
    )
    return result


async def _fetch(video_id: str, video: bool) -> tuple[Path, str]:
    try:
        return await _fetch_uncached(video_id, video)
    finally:
        _inflight.pop((video_id, video), None)


async def get_song(video_id: str, video: bool = False) -> tuple[Path, str]:
    if not config.is_valid_video_id(video_id):
        raise InvalidVideoId(video_id)

    started = time.monotonic()

    cached = await local_cache.get(video_id, video)
    if cached:
        logger.info(f"{video_id}: served from local cache ({time.monotonic() - started:.2f}s)")
        return cached

    key = (video_id, video)
    task = _inflight.get(key)
    if task is None:
        task = asyncio.get_running_loop().create_task(_fetch(video_id, video))
        task.add_done_callback(_consume_result)
        _inflight[key] = task
    else:
        logger.info(f"{video_id}: joined the {_kind(video)} request already in progress")

    return await asyncio.shield(task)


async def stop():
    tasks = list(_inflight.values())
    for task in tasks:
        task.cancel()
    if tasks:
        await asyncio.gather(*tasks, return_exceptions=True)


def stats() -> dict:
    return {"requests_in_progress": len(_inflight)}
