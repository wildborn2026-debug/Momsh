import logging
import re
import secrets
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse

from app import config, database, fallback_downloader, local_cache, song_service, userbot_pool

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(name)s] %(message)s")
logging.getLogger("pyrogram").setLevel(logging.WARNING)
logger = logging.getLogger("api")

_API_KEY_IN_TEXT = re.compile(r"(api_key=)[^&\s\"']*", re.IGNORECASE)


class _HideApiKey(logging.Filter):
    def filter(self, record: logging.LogRecord) -> bool:
        if isinstance(record.msg, str):
            record.msg = _API_KEY_IN_TEXT.sub(r"\1***", record.msg)
        if isinstance(record.args, tuple):
            record.args = tuple(
                _API_KEY_IN_TEXT.sub(r"\1***", a) if isinstance(a, str) else a
                for a in record.args
            )
        return True


logging.getLogger("uvicorn.access").addFilter(_HideApiKey())


class _SongFile(FileResponse):
    chunk_size = 1024 * 1024


@asynccontextmanager
async def lifespan(_: FastAPI):
    config.validate()
    await database.connect()
    await local_cache.start()
    await userbot_pool.start()
    await fallback_downloader.start()
    logger.info("API ready.")

    try:
        yield
    finally:
        for name, step in (
            ("song_service", song_service.stop),
            ("fallback_downloader", fallback_downloader.stop),
            ("local_cache", local_cache.stop),
            ("userbot_pool", userbot_pool.stop),
        ):
            try:
                await step()
            except Exception as ex:
                logger.error(f"shutdown: {name} failed to stop cleanly ({ex})")
        try:
            database.close()
        except Exception as ex:
            logger.error(f"shutdown: database failed to close cleanly ({ex})")


app = FastAPI(title="Music Cache API", lifespan=lifespan)


def _check_api_key(api_key: str):
    if not secrets.compare_digest(api_key.encode(), config.API_KEY.encode()):
        raise HTTPException(status_code=401, detail="Invalid API key")


@app.get("/download")
async def download(
    url: str = Query(..., description="YouTube video ID"),
    media_type: str = Query("audio", alias="type", pattern="^(audio|video)$"),
    api_key: str = Query(...),
):
    _check_api_key(api_key)

    if not config.is_valid_video_id(url):
        raise HTTPException(status_code=400, detail="invalid_video_id")

    is_video = media_type == "video"

    try:
        path, mime = await song_service.get_song(url, video=is_video)
    except song_service.InvalidVideoId:
        raise HTTPException(status_code=400, detail="invalid_video_id")
    except song_service.SongNotCached:
        raise HTTPException(status_code=404, detail="not_cached")
    except song_service.SongFetchFailed:
        raise HTTPException(status_code=503, detail="fetch_failed")
    except Exception:
        logger.exception(f"{url}: unexpected error")
        raise HTTPException(status_code=500, detail="internal_error")

    return _SongFile(path, media_type=mime, filename=f"{url}{path.suffix}")


@app.get("/health")
async def health():
    pool = userbot_pool.stats()
    cache = local_cache.stats()
    return {
        "status": "ok" if pool["ready"] > 0 else "degraded",
        "accounts": pool["accounts"],
        "accounts_ready": pool["ready"],
        "active_downloads": pool["active_downloads"],
        "requests_in_progress": song_service.stats()["requests_in_progress"],
        "cache_used_gb": round(cache["bytes"] / 1024**3, 2),
        "cache_limit_gb": round(cache["limit_bytes"] / 1024**3, 2),
        "cache_evicting": cache["evicting"],
        "fallback": fallback_downloader.stats(),
    }
