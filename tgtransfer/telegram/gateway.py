from __future__ import annotations

from typing import Any, Protocol, runtime_checkable

from tgtransfer.transfer.captions import CaptionResult
from tgtransfer.transfer.models import ChatInfo, MessageRef


class TelegramError(Exception):
    pass


class TransientError(TelegramError):
    pass


class DownloadAuthorizationExpired(TransientError):
    pass


class PermanentError(TelegramError):
    pass


class SourceAccessError(PermanentError):
    pass


class NonCopyableError(PermanentError):
    pass


class ExpiredFileReferenceError(TelegramError):
    pass


class FloodWaitError(TelegramError):
    def __init__(self, seconds: int, scope: str, identity: str, operation: str = ""):
        super().__init__(f"FloodWait for {seconds}s on {scope}:{identity}")
        self.seconds = max(1, int(seconds))
        self.scope = scope
        self.identity = identity
        self.operation = operation


@runtime_checkable
class AccountGateway(Protocol):
    account_id: str

    async def start(self) -> None: ...

    async def stop(self) -> None: ...

    async def resolve_chat(self, reference: str | int) -> ChatInfo: ...

    async def ensure_source_member(self, chat_id: int) -> None: ...

    async def ensure_destination_sendable(self, chat_id: int) -> None: ...

    async def list_sendable_chats(self, limit: int = 100) -> list[ChatInfo]: ...

    async def list_admin_chats(self, limit: int | None = 100) -> list[ChatInfo]: ...

    async def get_latest_message_id(self, chat_id: int) -> int: ...

    async def get_recent_messages(self, chat_id: int, limit: int) -> list[MessageRef]: ...

    async def get_messages(self, chat_id: int, message_ids: list[int]) -> list[MessageRef]: ...

    async def get_messages_in_range(self, chat_id: int, start_id: int, end_id: int) -> list[MessageRef]: ...

    async def get_message(self, chat_id: int, message_id: int) -> MessageRef | None: ...

    async def forward_messages(
        self,
        source_chat_id: int,
        dest_chat_id: int,
        message_ids: list[int],
        *,
        hide_header: bool = False,
        remove_caption: bool = False,
        reply_to_message_id: int | None = None,
    ) -> list[int]: ...

    async def copy_messages(
        self,
        source_chat_id: int,
        dest_chat_id: int,
        messages: list[MessageRef],
        captions: list[CaptionResult] | None,
        *,
        reply_to_message_id: int | None = None,
    ) -> list[int]: ...

    async def download_media(
        self,
        message: MessageRef,
        path: str,
        *,
        progress: Any = None,
        parallel: bool = True,
    ) -> str: ...

    async def download_cover(self, message: MessageRef, path: str) -> str | None: ...

    async def download_thumbnail(self, message: MessageRef, path: str) -> str | None: ...

    async def generate_thumbnail(self, video_path: str, path: str) -> str | None: ...

    async def generate_best_thumbnail(
        self, video_path: str, path: str, duration: float
    ) -> str | None: ...

    async def upload_media(
        self,
        dest_chat_id: int,
        path: str,
        message: MessageRef,
        caption: CaptionResult,
        *,
        thumb_path: str | None = None,
        reply_to_message_id: int | None = None,
        progress: Any = None,
    ) -> int: ...

    async def upload_media_group(
        self,
        dest_chat_id: int,
        paths: list[str],
        messages: list[MessageRef],
        captions: list[CaptionResult],
        *,
        thumb_paths: list[str | None] | None = None,
        reply_to_message_id: int | None = None,
        progress: Any = None,
    ) -> list[int]: ...

    async def send_text_message(
        self,
        dest_chat_id: int,
        text: str,
        *,
        parse_mode: str | None = None,
        entities: Any = None,
        reply_to_message_id: int | None = None,
    ) -> int: ...

    async def edit_message_text(
        self, chat_id: int, message_id: int, text: str
    ) -> bool: ...

    async def edit_message_caption(
        self, chat_id: int, message_id: int, text: str
    ) -> bool: ...
