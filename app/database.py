import logging

from motor.motor_asyncio import AsyncIOMotorClient

from app import config

logger = logging.getLogger("database")

_client: AsyncIOMotorClient | None = None
_col = None


async def connect():
    global _client, _col

    client = AsyncIOMotorClient(
        config.MONGO_URI,
        serverSelectionTimeoutMS=config.MONGO_TIMEOUT_MS,
        connectTimeoutMS=config.MONGO_TIMEOUT_MS,
        socketTimeoutMS=config.MONGO_TIMEOUT_MS,
    )

    try:
        await client.admin.command("ping")
    except Exception as ex:
        client.close()
        raise RuntimeError(
            f"Cannot reach MongoDB within {config.MONGO_TIMEOUT_MS}ms. "
            f"Check MONGO_URI and network access. ({type(ex).__name__}: {str(ex)[:300]})"
        ) from None

    _client = client
    _col = client[config.DB_NAME][config.COLLECTION]
    logger.info(f"MongoDB connected ({config.DB_NAME}.{config.COLLECTION})")


def close():
    global _client, _col
    if _client is not None:
        _client.close()
    _client = None
    _col = None


async def get_song(video_id: str) -> dict | None:
    return await _col.find_one({"_id": video_id}, {"a": 1, "v": 1})


async def save_msg_id(video_id: str, field: str, msg_id: int):
    await _col.update_one(
        {"_id": video_id},
        {"$set": {field: msg_id}},
        upsert=True,
    )
