from __future__ import annotations

import logging
from typing import Any

from motor.motor_asyncio import AsyncIOMotorClient, AsyncIOMotorDatabase

from tgtransfer.config import Settings

log = logging.getLogger("tgtransfer.db")


class Database:
    def __init__(self, client: Any, db: AsyncIOMotorDatabase, db_name: str):
        self.client = client
        self.db = db
        self.db_name = db_name

    @classmethod
    def connect(cls, settings: Settings) -> "Database":
        client = AsyncIOMotorClient(
            settings.mongo_uri,
            serverSelectionTimeoutMS=settings.mongo_timeout_ms,
            tz_aware=True,
        )
        return cls(client, client[settings.mongo_db], settings.mongo_db)

    @classmethod
    def wrap(cls, client: Any, db_name: str) -> "Database":
        return cls(client, client[db_name], db_name)

    async def ping(self) -> bool:
        try:
            await self.client.admin.command("ping")
            return True
        except Exception:
            return False

    async def ensure_indexes(self) -> None:
        await self.db.users.create_index("user_id", unique=True)
        await self.db.accounts.create_index([("user_id", 1), ("account_id", 1)], unique=True)
        await self.db.accounts.create_index("user_id")
        await self.db.runs.create_index("run_id", unique=True)
        await self.db.runs.create_index([("user_id", 1), ("created_at", -1)])
        await self.db.runs.create_index("status")
        await self.db.jobs.create_index("job_id", unique=True)
        await self.db.jobs.create_index([("user_id", 1), ("created_at", -1)])
        await self.db.jobs.create_index([("enabled", 1), ("next_run_at", 1)])
        await self.db.dedup.create_index(
            [("user_id", 1), ("source_chat_id", 1), ("source_message_id", 1), ("dest_chat_id", 1)],
            unique=True,
        )
        await self.db.dedup.create_index("user_id")
        await self.db.mappings.create_index(
            [
                ("scope", 1),
                ("source_chat_id", 1),
                ("source_message_id", 1),
                ("dest_chat_id", 1),
            ],
            unique=True,
        )
        await self.db.mappings.create_index([("scope", 1), ("updated_at", -1)])
        await self.db.floodwaits.create_index([("scope", 1), ("identity", 1)], unique=True)
        await self.db.floodwaits.create_index("until")
        await self.db.user_settings.create_index("user_id", unique=True)
        log.info("database indexes ensured", extra={"db": self.db_name})

    async def close(self) -> None:
        self.client.close()
