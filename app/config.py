import logging
import os
import re
from pathlib import Path

from dotenv import load_dotenv

load_dotenv()

logger = logging.getLogger("config")


def _get(name: str, default: str = "") -> str:
    return os.environ.get(name, default).strip()


def _get_int(name: str, default: int) -> int:
    val = _get(name, "")
    if not val:
        return default
    try:
        return int(val)
    except ValueError:
        raise RuntimeError(f"{name} must be a whole number, got {val!r}") from None


def _get_bool(name: str, default: bool) -> bool:
    val = _get(name, "").lower()
    if not val:
        return default
    if val in ("1", "true", "yes", "on"):
        return True
    if val in ("0", "false", "no", "off"):
        return False
    raise RuntimeError(f"{name} must be true or false, got {val!r}")


_SIZE_RE = re.compile(r"^(\d+(?:\.\d+)?)\s*([KMGT]?)I?B?$", re.IGNORECASE)
_SIZE_UNITS = {"": 1, "K": 1024, "M": 1024**2, "G": 1024**3, "T": 1024**4}


def _get_size(name: str, default: int) -> int:
    val = _get(name, "")
    if not val:
        return default
    m = _SIZE_RE.match(val.replace(",", "").replace("_", ""))
    if not m:
        raise RuntimeError(f"{name} must be bytes or a size like 100GB, got {val!r}")
    return int(float(m.group(1)) * _SIZE_UNITS[m.group(2).upper()])


HOST = _get("HOST", "0.0.0.0")
PORT = _get_int("PORT", 8000)
API_KEY = _get("API_KEY")

MONGO_URI = _get("MONGO_URI")
DB_NAME = _get("DB_NAME", "musicbot")
COLLECTION = _get("COLLECTION", "songs")
MONGO_TIMEOUT_MS = _get_int("MONGO_TIMEOUT_MS", 5000)

CHANNEL_ID = _get_int("CHANNEL_ID", 0)
CHANNEL_USERNAME = _get("CHANNEL_USERNAME")

API_ID = _get_int("API_ID", 0)
API_HASH = _get("API_HASH")

_MAX_SESSION_SLOTS = 50


def _load_session_strings() -> list[str]:
    found: list[str] = []

    for i in range(1, _MAX_SESSION_SLOTS + 1):
        s = _get(f"SESSION_STRING_{i}")
        if s:
            found.append(s)

    for s in _get("SESSION_STRINGS").split(","):
        s = s.strip()
        if s:
            found.append(s)

    return list(dict.fromkeys(found))


SESSION_STRINGS = _load_session_strings()

MAX_CONCURRENT_OPS = _get_int("MAX_CONCURRENT_OPS", 20)
MAX_FLOODWAIT_SECONDS = _get_int("MAX_FLOODWAIT_SECONDS", 60)
SLEEP_THRESHOLD = _get_int("SLEEP_THRESHOLD", 2)
ACCOUNT_ERROR_COOLDOWN = _get_int("ACCOUNT_ERROR_COOLDOWN", 30)
SEND_STARTUP_MESSAGE = _get_bool("SEND_STARTUP_MESSAGE", False)

LOCAL_CACHE_DIR = _get("LOCAL_CACHE_DIR", "downloaded")
LOCAL_CACHE_MAX_BYTES = _get_size("LOCAL_CACHE_MAX_BYTES", 60 * 1024**3)
LOCAL_CACHE_EVICT_COUNT = _get_int("LOCAL_CACHE_EVICT_COUNT", 40)
LOCAL_CACHE_TARGET_PERCENT = _get_int("LOCAL_CACHE_TARGET_PERCENT", 95)
LOCAL_CACHE_TARGET_BYTES = LOCAL_CACHE_MAX_BYTES * LOCAL_CACHE_TARGET_PERCENT // 100

FALLBACK_DOWNLOAD_DIR = _get("FALLBACK_DOWNLOAD_DIR", "downloads")
FALLBACK_WORKERS = _get_int("FALLBACK_WORKERS", 3)
FALLBACK_MIN_BYTES = _get_int("FALLBACK_MIN_BYTES", 50 * 1024)
FALLBACK_QUEUE_MAX = _get_int("FALLBACK_QUEUE_MAX", 1000)
FALLBACK_RETRY_COOLDOWN = _get_int("FALLBACK_RETRY_COOLDOWN", 300)

SHRUTI_API_URL = _get("SHRUTI_API_URL", "https://api.shrutibots.site").rstrip("/")
SHRUTI_API_KEY = _get("SHRUTI_API_KEY")

AUDIO_TIMEOUT = _get_int("AUDIO_TIMEOUT", 300)
VIDEO_TIMEOUT = _get_int("VIDEO_TIMEOUT", 600)
CHUNK_SIZE = _get_int("CHUNK_SIZE", 131072)

VIDEO_ID_PATTERN = _get("VIDEO_ID_PATTERN", r"^[A-Za-z0-9_-]{11}$")
try:
    _VIDEO_ID_RE = re.compile(VIDEO_ID_PATTERN)
except re.error as ex:
    raise RuntimeError(f"VIDEO_ID_PATTERN is not a valid regex ({ex})") from None


def is_valid_video_id(video_id: str) -> bool:
    if not video_id or len(video_id) > 64:
        return False
    if any(c in video_id for c in "/\\\x00") or video_id.startswith("."):
        return False
    return _VIDEO_ID_RE.fullmatch(video_id) is not None


_MIN_CACHE_BYTES = 64 * 1024**2


def validate():
    missing = []
    if not API_KEY:
        missing.append("API_KEY")
    if not MONGO_URI:
        missing.append("MONGO_URI")
    if not CHANNEL_ID:
        missing.append("CHANNEL_ID")
    if not API_ID or not API_HASH:
        missing.append("API_ID / API_HASH")
    if not SESSION_STRINGS:
        missing.append("SESSION_STRING_1 (at least one account required)")
    if missing:
        raise RuntimeError(f"Missing required .env values: {', '.join(missing)}")

    problems = []
    if LOCAL_CACHE_MAX_BYTES < _MIN_CACHE_BYTES:
        problems.append(
            f"LOCAL_CACHE_MAX_BYTES is only {LOCAL_CACHE_MAX_BYTES} bytes - too small. "
            "Write it as 100GB or as bytes (107374182400)."
        )
    if LOCAL_CACHE_EVICT_COUNT < 1:
        problems.append("LOCAL_CACHE_EVICT_COUNT must be at least 1")
    if not 50 <= LOCAL_CACHE_TARGET_PERCENT <= 99:
        problems.append("LOCAL_CACHE_TARGET_PERCENT must be between 50 and 99")
    if FALLBACK_WORKERS < 1:
        problems.append("FALLBACK_WORKERS must be at least 1")
    if FALLBACK_QUEUE_MAX < 1:
        problems.append("FALLBACK_QUEUE_MAX must be at least 1")
    if MAX_CONCURRENT_OPS < 1:
        problems.append("MAX_CONCURRENT_OPS must be at least 1")
    if Path(LOCAL_CACHE_DIR).resolve() == Path(FALLBACK_DOWNLOAD_DIR).resolve():
        problems.append(
            "LOCAL_CACHE_DIR and FALLBACK_DOWNLOAD_DIR point to the same folder. "
            "Cache eviction would delete songs waiting to be uploaded."
        )
    if problems:
        raise RuntimeError("Invalid .env values:\n - " + "\n - ".join(problems))

    shruti_ready = bool(SHRUTI_API_URL and SHRUTI_API_KEY)
    if not shruti_ready:
        logger.warning(
            "SHRUTI_API_KEY is not set in .env. Fallback downloads are disabled."
        )

    logger.info(
        f"Config OK: {len(SESSION_STRINGS)} account(s), "
        f"cache '{LOCAL_CACHE_DIR}' limit {LOCAL_CACHE_MAX_BYTES / 1024**3:.0f}GB "
        f"(evict {LOCAL_CACHE_EVICT_COUNT} biggest, then down to "
        f"{LOCAL_CACHE_TARGET_BYTES / 1024**3:.0f}GB), "
        f"fallback: shruti {'on' if shruti_ready else 'OFF'} "
        f"x{FALLBACK_WORKERS} worker(s)"
    )
