from __future__ import annotations

import uuid
from datetime import datetime, timedelta
from typing import Any

from motor.motor_asyncio import AsyncIOMotorDatabase
from pymongo import ReturnDocument

from tgtransfer.transfer.models import (
    RunRecord,
    RunStatus,
    TransferConfig,
    resolve_thumbnail_mode,
)
from tgtransfer.utils import as_utc, utcnow


class UsersRepository:
    def __init__(self, db: AsyncIOMotorDatabase):
        self.col = db.users

    async def ensure_user(self, user_id: int) -> dict[str, Any]:
        doc = await self.col.find_one({"user_id": user_id})
        if doc:
            return doc
        doc = {
            "user_id": user_id,
            "authorized": False,
            "authorized_by": None,
            "created_at": utcnow(),
            "active_account_id": None,
        }
        await self.col.update_one({"user_id": user_id}, {"$setOnInsert": doc}, upsert=True)
        return await self.col.find_one({"user_id": user_id}) or doc

    async def get(self, user_id: int) -> dict[str, Any] | None:
        return await self.col.find_one({"user_id": user_id})

    async def is_authorized(self, user_id: int, admin_ids: frozenset[int]) -> bool:
        if user_id in admin_ids:
            return True
        doc = await self.col.find_one({"user_id": user_id, "authorized": True})
        return doc is not None

    async def authorize(self, user_id: int, by: int, note: str | None = None) -> bool:
        result = await self.col.update_one(
            {"user_id": user_id},
            {
                "$set": {
                    "authorized": True,
                    "authorized_by": by,
                    "authorized_at": utcnow(),
                    "note": note,
                },
                "$setOnInsert": {"created_at": utcnow(), "active_account_id": None},
            },
            upsert=True,
        )
        return result.upserted_id is not None or result.modified_count > 0

    async def revoke(self, user_id: int) -> bool:
        result = await self.col.update_one(
            {"user_id": user_id, "authorized": True},
            {"$set": {"authorized": False, "revoked_at": utcnow()}},
        )
        return result.modified_count > 0

    async def list_authorized(self, limit: int = 50, offset: int = 0) -> list[dict[str, Any]]:
        cursor = self.col.find({"authorized": True}).sort("authorized_at", 1).skip(offset).limit(limit)
        return [doc async for doc in cursor]

    async def count_authorized(self) -> int:
        return await self.col.count_documents({"authorized": True})

    async def set_active_account(self, user_id: int, account_id: str | None) -> None:
        await self.col.update_one(
            {"user_id": user_id},
            {"$set": {"active_account_id": account_id, "updated_at": utcnow()}},
            upsert=True,
        )

    async def get_active_account(self, user_id: int) -> str | None:
        doc = await self.col.find_one({"user_id": user_id})
        return (doc or {}).get("active_account_id")


class AccountsRepository:
    def __init__(self, db: AsyncIOMotorDatabase):
        self.col = db.accounts

    async def add(
        self,
        user_id: int,
        phone: str,
        session_encrypted: str,
        label: str,
        telegram_user_id: int | None = None,
        username: str | None = None,
    ) -> str:
        account_id = uuid.uuid4().hex[:12]
        now = utcnow()
        await self.col.insert_one(
            {
                "user_id": user_id,
                "account_id": account_id,
                "phone": phone,
                "label": label,
                "session": session_encrypted,
                "telegram_user_id": telegram_user_id,
                "username": username,
                "created_at": now,
                "updated_at": now,
                "last_used_at": None,
            }
        )
        return account_id

    async def list(self, user_id: int) -> list[dict[str, Any]]:
        cursor = self.col.find({"user_id": user_id}).sort("created_at", 1)
        return [doc async for doc in cursor]

    async def get(self, user_id: int, account_id: str) -> dict[str, Any] | None:
        return await self.col.find_one({"user_id": user_id, "account_id": account_id})

    async def delete(self, user_id: int, account_id: str) -> bool:
        result = await self.col.delete_one({"user_id": user_id, "account_id": account_id})
        return result.deleted_count > 0

    async def touch(self, user_id: int, account_id: str) -> None:
        await self.col.update_one(
            {"user_id": user_id, "account_id": account_id},
            {"$set": {"last_used_at": utcnow()}},
        )

    async def count(self, user_id: int) -> int:
        return await self.col.count_documents({"user_id": user_id})


class RunsRepository:
    def __init__(self, db: AsyncIOMotorDatabase):
        self.col = db.runs

    async def create(self, run: RunRecord) -> None:
        await self.col.insert_one(run.to_db())

    async def save(self, run: RunRecord) -> None:
        run.updated_at = utcnow()
        await self.col.replace_one({"run_id": run.run_id}, run.to_db(), upsert=True)

    async def update(self, run_id: str, fields: dict[str, Any]) -> None:
        fields = dict(fields)
        fields["updated_at"] = utcnow()
        await self.col.update_one({"run_id": run_id}, {"$set": fields})

    async def get(self, run_id: str) -> RunRecord | None:
        doc = await self.col.find_one({"run_id": run_id})
        return RunRecord.from_db(doc) if doc else None

    async def list_active(self) -> list[RunRecord]:
        cursor = self.col.find(
            {
                "status": {
                    "$in": [
                        RunStatus.PENDING.value,
                        RunStatus.RUNNING.value,
                        RunStatus.PAUSED.value,
                        RunStatus.STOPPING.value,
                    ]
                }
            }
        ).sort("created_at", 1)
        return [RunRecord.from_db(doc) async for doc in cursor]

    async def list_user(self, user_id: int, limit: int = 10, offset: int = 0) -> list[RunRecord]:
        cursor = self.col.find({"user_id": user_id}).sort("created_at", -1).skip(offset).limit(limit)
        return [RunRecord.from_db(doc) async for doc in cursor]

    async def count_user(self, user_id: int) -> int:
        return await self.col.count_documents({"user_id": user_id})

    async def recent_for_user(self, user_id: int, limit: int = 100) -> list[RunRecord]:
        return await self.list_user(user_id, limit=limit)

    async def delete_user_runs(self, user_id: int) -> int:
        result = await self.col.delete_many({"user_id": user_id})
        return result.deleted_count


class JobsRepository:
    def __init__(self, db: AsyncIOMotorDatabase):
        self.col = db.jobs

    async def save(
        self,
        user_id: int,
        config: TransferConfig,
        job_id: str | None = None,
        next_run_at: datetime | None = None,
        enabled: bool = True,
    ) -> str:
        now = utcnow()
        job_id = job_id or uuid.uuid4().hex[:12]
        existing = await self.col.find_one({"job_id": job_id})
        doc = {
            "job_id": job_id,
            "user_id": user_id,
            "config": config.to_dict(),
            "enabled": enabled,
            "next_run_at": next_run_at,
            "updated_at": now,
        }
        if existing:
            await self.col.update_one({"job_id": job_id}, {"$set": doc})
        else:
            doc.update(
                {
                    "created_at": now,
                    "last_run_at": None,
                    "last_status": None,
                    "last_run_id": None,
                    "locked_until": None,
                }
            )
            await self.col.insert_one(doc)
        return job_id

    async def list(self, user_id: int, limit: int = 5, offset: int = 0) -> list[dict[str, Any]]:
        cursor = self.col.find({"user_id": user_id}).sort("created_at", -1).skip(offset).limit(limit)
        return [doc async for doc in cursor]

    async def count(self, user_id: int) -> int:
        return await self.col.count_documents({"user_id": user_id})

    async def get(self, user_id: int, job_id: str) -> dict[str, Any] | None:
        return await self.col.find_one({"user_id": user_id, "job_id": job_id})

    async def get_any(self, job_id: str) -> dict[str, Any] | None:
        return await self.col.find_one({"job_id": job_id})

    async def list_all_enabled(self) -> list[dict[str, Any]]:
        cursor = self.col.find({"enabled": True})
        return [doc async for doc in cursor]

    async def delete(self, user_id: int, job_id: str) -> bool:
        result = await self.col.delete_one({"user_id": user_id, "job_id": job_id})
        return result.deleted_count > 0

    async def claim_due(self, now: datetime, lock_seconds: int = 300) -> dict[str, Any] | None:
        doc = await self.col.find_one_and_update(
            {
                "enabled": True,
                "next_run_at": {"$lte": now},
                "$or": [
                    {"locked_until": {"$exists": False}},
                    {"locked_until": None},
                    {"locked_until": {"$lt": now}},
                ],
            },
            {"$set": {"locked_until": now + timedelta(seconds=lock_seconds), "last_started_at": now}},
            sort=[("next_run_at", 1)],
            return_document=ReturnDocument.AFTER,
        )
        return doc

    async def mark_run(
        self,
        job_id: str,
        *,
        next_run_at: datetime | None,
        status: str,
        run_id: str,
    ) -> None:
        await self.col.update_one(
            {"job_id": job_id},
            {
                "$set": {
                    "last_run_at": utcnow(),
                    "next_run_at": next_run_at,
                    "last_status": status,
                    "last_run_id": run_id,
                    "locked_until": None,
                    "updated_at": utcnow(),
                }
            },
        )

    async def note_result(self, job_id: str, status: str, run_id: str) -> None:
        await self.col.update_one(
            {"job_id": job_id},
            {
                "$set": {
                    "last_status": status,
                    "last_run_id": run_id,
                    "locked_until": None,
                    "updated_at": utcnow(),
                }
            },
        )

    async def set_enabled(self, user_id: int, job_id: str, enabled: bool) -> bool:
        result = await self.col.update_one(
            {"user_id": user_id, "job_id": job_id},
            {"$set": {"enabled": enabled, "updated_at": utcnow()}},
        )
        return result.modified_count > 0

    async def set_next_run(self, job_id: str, next_run_at: datetime | None) -> None:
        await self.col.update_one(
            {"job_id": job_id},
            {"$set": {"next_run_at": next_run_at, "updated_at": utcnow()}},
        )

    async def disable_for_user(self, user_id: int, reason: str) -> int:
        result = await self.col.update_many(
            {"user_id": user_id, "enabled": True},
            {"$set": {"enabled": False, "disabled_reason": reason, "updated_at": utcnow()}},
        )
        return result.modified_count

    async def disable_for_account(self, account_id: str, reason: str) -> int:
        result = await self.col.update_many(
            {"enabled": True, "config.account_id": account_id},
            {"$set": {"enabled": False, "disabled_reason": reason, "updated_at": utcnow()}},
        )
        return result.modified_count


class DedupRepository:
    def __init__(self, db: AsyncIOMotorDatabase):
        self.col = db.dedup

    async def seen(
        self, user_id: int, source_chat_id: int, source_message_id: int, dest_chat_id: int
    ) -> bool:
        doc = await self.col.find_one(
            {
                "user_id": user_id,
                "source_chat_id": source_chat_id,
                "source_message_id": source_message_id,
                "dest_chat_id": dest_chat_id,
            }
        )
        return doc is not None

    async def add(
        self, user_id: int, source_chat_id: int, source_message_id: int, dest_chat_id: int
    ) -> None:
        await self.col.update_one(
            {
                "user_id": user_id,
                "source_chat_id": source_chat_id,
                "source_message_id": source_message_id,
                "dest_chat_id": dest_chat_id,
            },
            {"$setOnInsert": {"created_at": utcnow()}},
            upsert=True,
        )

    async def clear(self, user_id: int) -> int:
        result = await self.col.delete_many({"user_id": user_id})
        return result.deleted_count

    async def count(self, user_id: int) -> int:
        return await self.col.count_documents({"user_id": user_id})


class MappingRepository:
    def __init__(self, db: AsyncIOMotorDatabase):
        self.col = db.mappings

    async def upsert(
        self,
        scope: str,
        source_chat_id: int,
        source_message_id: int,
        dest_chat_id: int,
        dest_message_id: int,
        source_text: str | None = None,
    ) -> None:
        await self.col.update_one(
            {
                "scope": scope,
                "source_chat_id": source_chat_id,
                "source_message_id": source_message_id,
                "dest_chat_id": dest_chat_id,
            },
            {
                "$set": {
                    "dest_message_id": dest_message_id,
                    "source_text": source_text,
                    "updated_at": utcnow(),
                }
            },
            upsert=True,
        )

    async def for_source(
        self, scope: str, source_chat_id: int, source_message_id: int
    ) -> list[dict[str, Any]]:
        cursor = self.col.find(
            {
                "scope": scope,
                "source_chat_id": source_chat_id,
                "source_message_id": source_message_id,
            }
        )
        return [doc async for doc in cursor]

    async def recent_for_scope(self, scope: str, limit: int = 50) -> list[dict[str, Any]]:
        cursor = self.col.find({"scope": scope}).sort("updated_at", -1).limit(limit)
        return [doc async for doc in cursor]

    async def update_source_text(
        self, scope: str, source_chat_id: int, source_message_id: int, source_text: str | None
    ) -> None:
        await self.col.update_many(
            {
                "scope": scope,
                "source_chat_id": source_chat_id,
                "source_message_id": source_message_id,
            },
            {"$set": {"source_text": source_text, "updated_at": utcnow()}},
        )

    async def delete_for_scope(self, scope: str) -> int:
        result = await self.col.delete_many({"scope": scope})
        return result.deleted_count


class FloodWaitRepository:
    def __init__(self, db: AsyncIOMotorDatabase):
        self.col = db.floodwaits

    async def set(self, scope: str, identity: str, seconds: int, reason: str = "") -> datetime:
        until = utcnow() + timedelta(seconds=max(0, seconds))
        await self.col.update_one(
            {"scope": scope, "identity": identity},
            {
                "$set": {
                    "seconds": seconds,
                    "reason": reason,
                    "updated_at": utcnow(),
                },
                "$max": {"until": until},
            },
            upsert=True,
        )
        return until

    async def get(self, scope: str, identity: str) -> dict[str, Any] | None:
        doc = await self.col.find_one({"scope": scope, "identity": identity})
        if not doc:
            return None
        until = as_utc(doc.get("until"))
        if until and until <= utcnow():
            return None
        if until:
            doc["until"] = until
        return doc

    async def remaining(self, scope: str, identity: str) -> float:
        doc = await self.get(scope, identity)
        if not doc or not doc.get("until"):
            return 0.0
        return max(0.0, (doc["until"] - utcnow()).total_seconds())

    async def clear(
        self, scope: str, identity: str, *, through: datetime | None = None
    ) -> None:
        query: dict[str, Any] = {"scope": scope, "identity": identity}
        if through is not None:
            query["until"] = {"$lte": through}
        await self.col.delete_one(query)

    async def active(self) -> list[dict[str, Any]]:
        now = utcnow()
        cursor = self.col.find({})
        result = []
        for doc in await cursor.to_list(length=1000):
            until = as_utc(doc.get("until"))
            if until and until > now:
                doc["until"] = until
                result.append(doc)
        return result


class SettingsRepository:
    def __init__(self, db: AsyncIOMotorDatabase):
        self.col = db.user_settings

    async def get(self, user_id: int) -> dict[str, Any]:
        doc = await self.col.find_one({"user_id": user_id})
        defaults = {
            "user_id": user_id,
            "custom_caption": None,
            "quick_caption_mode": "keep",
            "quick_preserve_thumbnail": True,
            "quick_generate_thumbnail": True,
            "quick_thumbnail_mode": "preserve",
            "default_delay_seconds": None,
            "retry_count": None,
            "thumbnail_behavior": "preserve_then_generate",
            "progress_preferences": {"show_details": True},
            "timezone": "UTC",
        }
        if doc:
            defaults.update({k: v for k, v in doc.items() if k != "_id"})
            if "quick_thumbnail_mode" not in doc:
                defaults["quick_thumbnail_mode"] = resolve_thumbnail_mode(
                    None,
                    preserve_thumbnail=bool(defaults["quick_preserve_thumbnail"]),
                    generate_thumbnail=bool(defaults["quick_generate_thumbnail"]),
                )
        return defaults

    async def save(self, user_id: int, fields: dict[str, Any]) -> None:
        fields = {k: v for k, v in fields.items() if k != "_id" and k != "user_id"}
        fields["updated_at"] = utcnow()
        await self.col.update_one(
            {"user_id": user_id},
            {"$set": fields, "$setOnInsert": {"user_id": user_id, "created_at": utcnow()}},
            upsert=True,
        )


class StatsRepository:
    def __init__(self, db: AsyncIOMotorDatabase):
        self.runs = db.runs

    async def for_user(self, user_id: int) -> dict[str, Any]:
        cursor = self.runs.find({"user_id": user_id}).sort("created_at", -1).limit(500)
        runs = [doc async for doc in cursor]
        return _aggregate_runs(runs)

    async def global_stats(self, limit: int = 2000) -> dict[str, Any]:
        cursor = self.runs.find({}).sort("created_at", -1).limit(limit)
        runs = [doc async for doc in cursor]
        result = _aggregate_runs(runs)
        result["distinct_users"] = len({doc.get("user_id") for doc in runs})
        return result


def _aggregate_runs(runs: list[dict[str, Any]]) -> dict[str, Any]:
    by_status: dict[str, int] = {}
    by_mode: dict[str, int] = {}
    completed = 0
    failed = 0
    bytes_total = 0
    for doc in runs:
        status = doc.get("status", "unknown")
        by_status[status] = by_status.get(status, 0) + 1
        config = doc.get("config") or {}
        mode = config.get("mode", "unknown")
        by_mode[mode] = by_mode.get(mode, 0) + 1
        counters = doc.get("counters") or {}
        completed += int(counters.get("completed", 0))
        failed += int(counters.get("failed", 0))
        bytes_total += int(counters.get("bytes", 0))
    return {
        "runs": len(runs),
        "completed_items": completed,
        "failed_items": failed,
        "bytes": bytes_total,
        "by_status": by_status,
        "by_mode": by_mode,
        "recent": runs[:10],
    }


class Repositories:
    def __init__(self, db: AsyncIOMotorDatabase):
        self.users = UsersRepository(db)
        self.accounts = AccountsRepository(db)
        self.runs = RunsRepository(db)
        self.jobs = JobsRepository(db)
        self.dedup = DedupRepository(db)
        self.mappings = MappingRepository(db)
        self.floodwaits = FloodWaitRepository(db)
        self.settings = SettingsRepository(db)
        self.stats = StatsRepository(db)
        self.db = db
