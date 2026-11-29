from __future__ import annotations

import asyncio
from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from typing import Any

import pytest
from mongomock_motor import AsyncMongoMockClient

from tgtransfer.config import Settings
from tgtransfer.crypto import SessionCipher
from tgtransfer.db.database import Database
from tgtransfer.db.repositories import Repositories
from tgtransfer.telegram.gateway import (
    AccountGateway,
    ExpiredFileReferenceError,
    FloodWaitError,
    NonCopyableError,
    PermanentError,
    TransientError,
)
from tgtransfer.transfer.models import ChatInfo, MediaKind, MessageRef, TransferConfig


def make_settings(tmp_path, **overrides: Any) -> Settings:
    base = Settings(
        api_id=12345,
        api_hash="0123456789abcdef0123456789abcdef",
        bot_token="123456:TESTTOKEN",
        mongo_uri="mongodb://localhost:27017",
        mongo_db="tgtransfer_test",
        session_encryption_key=SessionCipher.generate_key(),
        admin_ids=frozenset({1}),
        contact_url="https://t.me/admin",
        download_dir=str(tmp_path / "downloads"),
        fetch_window=50,
        metadata_concurrency=2,
        default_retry_count=2,
        default_delay_seconds=0.0,
        max_concurrent_tasks=2,
        progress_edit_interval=0.01,
        progress_chat_interval=0.01,
        floodwait_margin=0.0,
        scheduler_interval=0.01,
        parallel_min_file_size=1,
        parallel_workers=2,
        download_prefetch_workers=5,
        chunk_part_size=4096,
        chunk_operation_timeout=10,
        chunk_stall_timeout=5,
        mongo_timeout_ms=1000,
        log_file="",
    )
    return replace(base, **overrides) if overrides else base


async def make_repos() -> Repositories:
    client = AsyncMongoMockClient()
    database = Database.wrap(client, "tgtransfer_test")
    await database.ensure_indexes()
    return Repositories(database.db)


def message(
    message_id: int,
    *,
    kind: MediaKind = MediaKind.NONE,
    text: str | None = None,
    caption: str | None = None,
    file_size: int = 0,
    media_group_id: str | None = None,
    is_service: bool = False,
    reply_to: int | None = None,
) -> MessageRef:
    has_media = kind is not MediaKind.NONE
    return MessageRef(
        chat_id=-1001,
        message_id=message_id,
        kind=kind,
        text=text,
        caption=caption,
        file_size=file_size,
        media_group_id=media_group_id,
        is_service=is_service,
        has_media=has_media,
        date=datetime(2024, 1, 1, tzinfo=timezone.utc),
        link=f"https://t.me/testchannel/{message_id}",
        reply_to_message_id=reply_to,
    )


def make_config(
    destinations: list[int] | None = None,
    *,
    mode: str = "copy",
    count: int | None = 3,
    start_id: int | None = None,
    end_id: int | None = None,
    options: dict | None = None,
    delay: float = 0.0,
    filter_value: str = "everything",
) -> TransferConfig:
    from tgtransfer.transfer.models import (
        Destination,
        FilterType,
        TransferMode,
        TransferOptions,
    )

    destination_ids = destinations or [-2002]
    return TransferConfig(
        account_id="acc-1",
        source=ChatInfo(chat_id=-1001, title="Source", username="testchannel"),
        destinations=[
            Destination(chat_id=chat_id, title=f"Dest {chat_id}", username=None)
            for chat_id in destination_ids
        ],
        mode=TransferMode(mode),
        filter=FilterType(filter_value),
        count=count if start_id is None else None,
        start_id=start_id,
        end_id=end_id,
        options=TransferOptions.from_dict(options or {}),
        delay_seconds=delay,
    )


class FakeGateway:
    def __init__(self, messages: list[MessageRef] | None = None):
        self.account_id = "acc-1"
        self.messages = {item.message_id: item for item in messages or []}
        self.latest = max(self.messages, default=0)
        self.forward_calls: list[tuple[int, int, list[int]]] = []
        self.copy_calls: list[tuple[int, int, list[int]]] = []
        self.copy_captions: list[Any] = []
        self.download_calls: list[int] = []
        self.upload_calls: list[int] = []
        self.album_calls = 0
        self.edits: list[tuple[int, int, str]] = []
        self.text_calls: list[tuple[int, str]] = []
        self.caption_edits: list[tuple[int, int, str]] = []
        self.copy_error: Exception | None = None
        self.forward_error: Exception | None = None
        self.download_error: Exception | None = None
        self.upload_error: Exception | None = None
        self.copy_gate: asyncio.Event | None = None
        self.copy_started = asyncio.Event()
        self.sent: list[tuple[int, list[int]]] = []
        self.next_id = 9000

    def _new_id(self) -> int:
        self.next_id += 1
        return self.next_id

    async def start(self) -> None:
        return None

    async def stop(self) -> None:
        return None

    async def resolve_chat(self, reference: Any) -> ChatInfo:
        value = reference
        if isinstance(value, str):
            try:
                value = int(value)
            except ValueError:
                return ChatInfo(chat_id=-1001, title="Source", username="testchannel")
        if isinstance(value, int) and value != -1001:
            return ChatInfo(chat_id=value, title=f"Chat {value}", username=None)
        return ChatInfo(chat_id=-1001, title="Source", username="testchannel")

    async def list_sendable_chats(self, limit: int = 100) -> list[ChatInfo]:
        return [ChatInfo(chat_id=-2002, title="Dest", username=None)]

    async def list_admin_chats(self, limit: int = 100) -> list[ChatInfo]:
        return [ChatInfo(chat_id=-1001, title="Source", username="testchannel")]

    async def get_latest_message_id(self, chat_id: int) -> int:
        return self.latest

    async def ensure_source_member(self, chat_id: int) -> None:
        # In tests, sources always have negative chat_ids (channels/groups), so this is a no-op.
        pass

    async def get_recent_messages(self, chat_id: int, limit: int) -> list[MessageRef]:
        ordered = sorted(self.messages.values(), key=lambda item: item.message_id)
        return ordered[-limit:]

    async def get_messages(self, chat_id: int, message_ids: list[int]) -> list[MessageRef]:
        return [
            self.messages[message_id]
            for message_id in message_ids
            if message_id in self.messages
        ]

    async def get_message(self, chat_id: int, message_id: int) -> MessageRef | None:
        return self.messages.get(message_id)

    async def forward_messages(
        self,
        source_chat_id: int,
        dest_chat_id: int,
        message_ids: list[int],
        *,
        hide_header: bool = False,
        remove_caption: bool = False,
        reply_to_message_id: int | None = None,
    ) -> list[int]:
        self.forward_calls.append((source_chat_id, dest_chat_id, list(message_ids)))
        if self.forward_error is not None:
            error = self.forward_error
            self.forward_error = None
            raise error
        if self.copy_gate is not None:
            self.copy_started.set()
            await self.copy_gate.wait()
        ids = [self._new_id() for _ in message_ids]
        self.sent.append((dest_chat_id, ids))
        return ids

    async def copy_messages(
        self,
        source_chat_id: int,
        dest_chat_id: int,
        messages: list[MessageRef],
        captions: Any,
        *,
        reply_to_message_id: int | None = None,
    ) -> list[int]:
        self.copy_calls.append(
            (source_chat_id, dest_chat_id, [item.message_id for item in messages])
        )
        self.copy_captions.append(captions)
        if self.copy_error is not None:
            error = self.copy_error
            self.copy_error = None
            raise error
        if self.copy_gate is not None:
            self.copy_started.set()
            await self.copy_gate.wait()
        ids = [self._new_id() for _ in messages]
        self.sent.append((dest_chat_id, ids))
        return ids

    async def download_media(
        self,
        message: MessageRef,
        path: str,
        progress: Any = None,
        parallel: bool = False,
    ) -> str:
        self.download_calls.append(message.message_id)
        if self.download_error is not None:
            error = self.download_error
            self.download_error = None
            raise error
        if self.copy_gate is not None:
            self.copy_started.set()
            await self.copy_gate.wait()
        with open(path, "wb") as handle:
            handle.write(b"x" * max(1, message.file_size or 1))
        if progress:
            progress(message.file_size or 1, message.file_size or 1)
        return path

    async def download_cover(self, message: MessageRef, path: str) -> str | None:
        return None

    async def download_thumbnail(self, message: MessageRef, path: str) -> str | None:
        return None

    async def generate_thumbnail(self, video_path: str, path: str) -> str | None:
        return None

    async def upload_media(
        self,
        dest_chat_id: int,
        path: str,
        message: MessageRef,
        caption: Any,
        *,
        thumb_path: str | None = None,
        reply_to_message_id: int | None = None,
        progress: Any = None,
    ) -> int:
        self.upload_calls.append(message.message_id)
        if self.upload_error is not None:
            error = self.upload_error
            self.upload_error = None
            raise error
        if progress:
            progress(message.file_size, message.file_size)
        new_id = self._new_id()
        self.sent.append((dest_chat_id, [new_id]))
        return new_id

    async def upload_media_group(
        self,
        dest_chat_id: int,
        paths: list[str],
        messages: list[MessageRef],
        captions: Any,
        *,
        thumb_paths: list[str | None] | None = None,
        reply_to_message_id: int | None = None,
        progress: Any = None,
    ) -> list[int]:
        self.album_calls += 1
        if progress:
            total = sum(message.file_size for message in messages)
            progress(total, total)
        ids = [self._new_id() for _ in messages]
        self.sent.append((dest_chat_id, ids))
        return ids

    async def send_text_message(
        self,
        dest_chat_id: int,
        text: str,
        *,
        parse_mode: str | None = None,
        entities: Any = None,
        reply_to_message_id: int | None = None,
    ) -> int:
        self.text_calls.append((dest_chat_id, text))
        new_id = self._new_id()
        self.sent.append((dest_chat_id, [new_id]))
        return new_id

    async def edit_message_text(self, chat_id: int, message_id: int, text: str) -> bool:
        self.edits.append((chat_id, message_id, text))
        return True

    async def edit_message_caption(self, chat_id: int, message_id: int, text: str) -> bool:
        self.caption_edits.append((chat_id, message_id, text))
        return True


class FakeProvider:
    def __init__(self, gateway: FakeGateway):
        self.gateway = gateway

    async def get_gateway(self, user_id: int, account_id: str) -> FakeGateway:
        return self.gateway


@dataclass
class FakeSink:
    updates: list[Any] = field(default_factory=list)
    finals: list[tuple[Any, str]] = field(default_factory=list)
    notices: list[tuple[int, int, str]] = field(default_factory=list)

    async def update(self, snapshot: Any) -> None:
        self.updates.append(snapshot)

    async def final(self, snapshot: Any, report: str) -> None:
        self.finals.append((snapshot, report))

    async def notice(self, user_id: int, chat_id: int, text: str) -> None:
        self.notices.append((user_id, chat_id, text))


async def wait_for(predicate, timeout: float = 5.0, interval: float = 0.01) -> None:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while loop.time() < deadline:
        if predicate():
            return
        await asyncio.sleep(interval)
    raise AssertionError("condition was not met before timeout")


async def run_engine(engine, run_id: str, timeout: float = 5.0):
    async def terminal() -> bool:
        runtime = engine.get_runtime(run_id)
        return runtime is not None and runtime.run.status.terminal

    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while loop.time() < deadline:
        runtime = engine.get_runtime(run_id)
        if runtime and runtime.run.status.terminal:
            return runtime
        await asyncio.sleep(0.01)
    raise AssertionError("engine run did not finish before timeout")


@pytest.fixture
def settings(tmp_path):
    return make_settings(tmp_path)


@pytest.fixture
async def repos():
    return await make_repos()
