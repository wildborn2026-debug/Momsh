import asyncio
import contextlib
import io
import logging
import random
import time
from pathlib import Path

from pyrogram import Client
from pyrogram.errors import (
    ChannelInvalid,
    FloodWait,
    Forbidden,
    InternalServerError,
    MessageIdInvalid,
    NotAcceptable,
    PeerIdInvalid,
    ServiceUnavailable,
    Unauthorized,
)

from app import config

logger = logging.getLogger("userbot_pool")

_ACCOUNT_ERRORS = (
    OSError,
    asyncio.TimeoutError,
    Unauthorized,
    Forbidden,
    NotAcceptable,
    InternalServerError,
    ServiceUnavailable,
    ChannelInvalid,
    PeerIdInvalid,
)

_MEDIA_EXTS = (
    ".mp3", ".m4a", ".aac", ".ogg", ".opus", ".wav", ".flac",
    ".mp4", ".mkv", ".webm", ".mov",
)


class MediaNotFound(Exception):
    pass


class AllAccountsUnavailable(Exception):
    pass


class DiskError(Exception):
    pass


class IncompleteDownload(Exception):
    pass


class _Account:
    __slots__ = ("client", "name", "flood_until", "error_until", "active")

    def __init__(self, client: Client):
        self.client = client
        self.name = client.name
        self.flood_until = 0.0
        self.error_until = 0.0
        self.active = 0

    def cooldown_left(self) -> float:
        return max(self.flood_until, self.error_until) - time.monotonic()


_accounts: list[_Account] = []
_op_semaphore: asyncio.Semaphore | None = None


async def _resolve_channel(client: Client, index: int):
    if config.CHANNEL_USERNAME:
        try:
            return await client.get_chat(config.CHANNEL_USERNAME)
        except Exception as ex:
            logger.warning(f"Userbot {index}: username resolve failed ({ex}), trying ID.")

    try:
        return await client.get_chat(config.CHANNEL_ID)
    except Exception as ex:
        logger.error(f"Userbot {index}: channel peer NOT resolved ({ex}).")
        return None


async def start():
    global _op_semaphore
    _op_semaphore = asyncio.Semaphore(config.MAX_CONCURRENT_OPS)

    for i, session in enumerate(config.SESSION_STRINGS, start=1):
        client = Client(
            name=f"userbot_{i}",
            api_id=config.API_ID,
            api_hash=config.API_HASH,
            session_string=session,
            sleep_threshold=config.SLEEP_THRESHOLD,
        )

        try:
            await client.start()
            me = await client.get_me()
        except Exception as ex:
            logger.error(f"Userbot {i}: failed to start ({ex}). Skipping this account.")
            with contextlib.suppress(Exception):
                await client.stop()
            continue

        label = f"@{me.username}" if me.username else str(me.id)
        logger.info(f"Userbot {i} connected as {label}")

        chat = await _resolve_channel(client, i)
        if chat is None:
            logger.error(f"Userbot {i}: cannot reach the channel, account left out of the pool.")
            with contextlib.suppress(Exception):
                await client.stop()
            continue

        if config.SEND_STARTUP_MESSAGE:
            try:
                await client.send_message(chat.id, f"Assistant {i} Online - {label}")
            except Exception as ex:
                logger.error(f"Userbot {i}: startup message failed ({ex})")

        _accounts.append(_Account(client))

    if not _accounts:
        raise RuntimeError("No userbot account could be started and reach the channel.")

    logger.info(f"Userbot pool ready with {len(_accounts)} account(s).")


async def stop():
    for account in _accounts:
        with contextlib.suppress(Exception):
            await account.client.stop()
    _accounts.clear()


def stats() -> dict:
    return {
        "accounts": len(_accounts),
        "ready": sum(1 for a in _accounts if a.cooldown_left() <= 0),
        "active_downloads": sum(a.active for a in _accounts),
    }


def _ordered_accounts() -> list[_Account]:
    ready = [a for a in _accounts if a.cooldown_left() <= 0]
    ready.sort(key=lambda a: (a.active, random.random()))
    return ready


def _shortest_cooldown() -> float | None:
    waits = [w for w in (a.cooldown_left() for a in _accounts) if w > 0]
    return min(waits) if waits else None


def _mark_flood(account: _Account, ex: FloodWait):
    seconds = int(getattr(ex, "value", 0) or 0) or 1
    account.flood_until = max(account.flood_until, time.monotonic() + seconds)
    logger.warning(f"{account.name} flood-waited {seconds}s, switching to another account.")


def _mark_error(account: _Account, ex: Exception):
    if isinstance(ex, _ACCOUNT_ERRORS):
        account.error_until = time.monotonic() + config.ACCOUNT_ERROR_COOLDOWN
        logger.warning(
            f"{account.name} failed ({type(ex).__name__}: {ex}), "
            f"skipping it for {config.ACCOUNT_ERROR_COOLDOWN}s."
        )
    else:
        logger.warning(
            f"{account.name} could not serve this request ({type(ex).__name__}: {ex}), "
            "trying next account."
        )


async def _run(action, label: str):
    for round_no in range(2):
        async with _op_semaphore:
            for account in _ordered_accounts():
                if account.cooldown_left() > 0:
                    continue
                account.active += 1
                try:
                    return await action(account)
                except (MediaNotFound, DiskError):
                    raise
                except FloodWait as ex:
                    _mark_flood(account, ex)
                except Exception as ex:
                    _mark_error(account, ex)
                finally:
                    account.active -= 1

        wait = _shortest_cooldown()
        if round_no == 0 and wait is not None and wait <= config.MAX_FLOODWAIT_SECONDS:
            logger.warning(f"{label}: no account available, waiting {wait:.0f}s then retrying once.")
            await asyncio.sleep(wait + 0.2)
            continue
        break

    raise AllAccountsUnavailable(f"{label}: no account could do it right now")


def _pick_media(msg):
    if msg is None or getattr(msg, "empty", False):
        return None

    media = msg.audio or msg.video
    if media is not None:
        return media

    doc = msg.document
    if doc is None:
        return None

    mime = (getattr(doc, "mime_type", "") or "").lower()
    name = (getattr(doc, "file_name", "") or "").lower()
    if mime.startswith(("audio/", "video/")) or name.endswith(_MEDIA_EXTS):
        return doc
    return None


def _write(handle, data: bytes):
    try:
        handle.write(data)
    except OSError as ex:
        raise DiskError(f"write failed for {handle.name}: {ex}") from ex


def _close(handle):
    try:
        handle.close()
    except OSError as ex:
        raise DiskError(f"closing {handle.name} failed: {ex}") from ex


def _remove(path: Path):
    with contextlib.suppress(OSError):
        path.unlink(missing_ok=True)


async def _stream_to_file(client: Client, media, dest: Path) -> int:
    try:
        handle = open(dest, "wb")
    except OSError as ex:
        raise DiskError(f"cannot create {dest.name}: {ex}") from ex

    written = 0
    try:
        async for chunk in client.stream_media(media):
            await asyncio.to_thread(_write, handle, chunk)
            written += len(chunk)
        await asyncio.to_thread(_close, handle)
    except BaseException:
        with contextlib.suppress(OSError):
            handle.close()
        raise
    return written


async def download_from_channel(msg_id: int, dest: Path) -> int:
    async def action(account: _Account) -> int:
        try:
            msg = await account.client.get_messages(config.CHANNEL_ID, msg_id)
        except MessageIdInvalid as ex:
            raise MediaNotFound(f"msg_id={msg_id} is invalid") from ex

        media = _pick_media(msg)
        if media is None:
            raise MediaNotFound(f"msg_id={msg_id} was deleted or has no audio/video")

        started = time.monotonic()
        try:
            written = await _stream_to_file(account.client, media, dest)
            expected = getattr(media, "file_size", 0) or 0
            if written == 0:
                raise IncompleteDownload("received 0 bytes")
            if expected and written != expected:
                raise IncompleteDownload(f"received {written} of {expected} bytes")
        except BaseException:
            _remove(dest)
            raise

        logger.info(
            f"msg_id={msg_id}: downloaded {written / 1024**2:.0f}MB in "
            f"{time.monotonic() - started:.1f}s via {account.name}"
        )
        return written

    return await _run(action, f"download msg_id={msg_id}")


async def upload_to_channel(file_bytes: bytes, file_name: str, video_id: str, is_video: bool) -> int | None:
    async def action(account: _Account) -> int:
        buf = io.BytesIO(file_bytes)
        buf.name = file_name
        if is_video:
            sent = await account.client.send_video(
                chat_id=config.CHANNEL_ID,
                video=buf,
                caption=video_id,
            )
        else:
            sent = await account.client.send_audio(
                chat_id=config.CHANNEL_ID,
                audio=buf,
                caption=video_id,
            )
        return sent.id

    try:
        return await _run(action, f"upload {video_id}")
    except AllAccountsUnavailable:
        logger.error("upload_to_channel: no account available, upload skipped.")
        return None
