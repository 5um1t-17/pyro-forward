from __future__ import annotations

import asyncio
import inspect
import logging
import os
import shutil
import struct
import time
from typing import Any

import pyrogram
from pyrogram import enums, errors
from pyrogram import raw as pyro_raw, utils
from pyrogram.file_id import FileId
from pyrogram.errors import RPCError
from pyrogram.types import InputMediaAnimation, InputMediaAudio, InputMediaDocument, InputMediaPhoto, InputMediaVideo, Message

from tgtransfer.config import Settings
from tgtransfer.telegram.gateway import (
    ChatInfo,
    ExpiredFileReferenceError,
    FloodWaitError,
    NonCopyableError,
    PermanentError,
    SourceAccessError,
    TransientError,
)
from tgtransfer.telegram.parallel import ParallelUnavailable, discard_download_state, parallel_download, partial_download_bytes
from tgtransfer.telegram.download_sessions import CDNDownloadRequired
from tgtransfer.telegram.thumbnails import is_blank_thumbnail, render_best_thumbnail, render_thumbnail
from tgtransfer.transfer.captions import CaptionResult
from tgtransfer.transfer.models import MediaKind, MessageRef
from tgtransfer.utils import message_link

log = logging.getLogger("tgtransfer.telegram.gateway")

PERMANENT_ERRORS = (
    errors.ChatWriteForbidden,
    errors.ChatAdminRequired,
    errors.UserBannedInChannel,
    errors.ChannelPrivate,
    errors.ChannelInvalid,
    errors.PeerIdInvalid,
    errors.MessageIdInvalid,
    errors.MediaEmpty,
    errors.MediaCaptionTooLong,
    errors.MediaInvalid,
    errors.MediaGroupedInvalid,
    errors.BadRequest,
)
TRANSIENT_ERRORS = (
    errors.InternalServerError,
    errors.ServiceUnavailable,
    errors.Timeout,
    errors.FilePartMissing,
    errors.FilePartInvalid,
    errors.FilePartsInvalid,
    errors.FilePart0Missing,
    errors.FilePartEmpty,
    ConnectionError,
    asyncio.TimeoutError,
)


def classify_media(message: Message) -> MediaKind:
    if message.service is not None:
        return MediaKind.NONE
    if message.video:
        # Telegram's typed video field is authoritative. Some sources attach
        # a .gif filename or a stale image/gif MIME type to an MP4 video; that
        # must not turn a normal video into an animation on re-upload.
        return MediaKind.VIDEO
    if message.video_note:
        return MediaKind.VIDEO_NOTE
    if message.animation:
        animation_name = (getattr(message.animation, "file_name", "") or "").casefold()
        animation_mime = (getattr(message.animation, "mime_type", "") or "").casefold()
        if animation_name.endswith(".gif") or animation_mime == "image/gif":
            return MediaKind.ANIMATION
        if animation_name.endswith(".mp4") or animation_mime == "video/mp4":
            # Telegram/Pyrofork can expose silent MP4 uploads through the
            # animation field. Keep actual GIF files as animations; route MP4
            # payloads through the video filter and video sender.
            return MediaKind.VIDEO
        return MediaKind.ANIMATION
    if message.document:
        doc = message.document
        if (getattr(doc, "file_name", "") or "").casefold().endswith(".gif") or getattr(doc, "mime_type", "") == "image/gif":
            return MediaKind.ANIMATION
        return MediaKind.DOCUMENT
    if message.photo:
        return MediaKind.PHOTO
    if message.audio:
        return MediaKind.AUDIO
    if message.voice:
        return MediaKind.VOICE
    if message.sticker:
        return MediaKind.STICKER
    if message.media is not None:
        return MediaKind.OTHER
    return MediaKind.NONE


def media_object(message: Message) -> Any:
    for attribute in (
        "video",
        "video_note",
        "animation",
        "photo",
        "document",
        "audio",
        "voice",
        "sticker",
    ):
        value = getattr(message, attribute, None)
        if value:
            return value
    return None


def _is_gif_payload(path: str) -> bool:
    try:
        with open(path, "rb") as stream:
            return stream.read(6).startswith((b"GIF87a", b"GIF89a"))
    except OSError:
        return False


def _mp4_has_audio_track(path: str) -> bool | None:
    """Read MP4 track metadata directly, without relying on MediaInfo binaries."""
    try:
        file_size = os.path.getsize(path)
        with open(path, "rb") as stream:
            def boxes(start: int, end: int):
                offset = start
                while offset + 8 <= end:
                    stream.seek(offset)
                    header = stream.read(8)
                    if len(header) != 8:
                        return
                    box_size, box_type = struct.unpack(">I4s", header)
                    header_size = 8
                    if box_size == 1:
                        extended = stream.read(8)
                        if len(extended) != 8:
                            return
                        box_size = struct.unpack(">Q", extended)[0]
                        header_size = 16
                    elif box_size == 0:
                        box_size = end - offset
                    if box_size < header_size or offset + box_size > end:
                        return
                    payload = offset + header_size
                    box_end = offset + box_size
                    yield box_type, payload, box_end
                    offset = box_end

            for box_type, payload, box_end in boxes(0, file_size):
                if box_type != b"moov":
                    continue
                has_video_track = False
                for track_type, track_payload, track_end in boxes(payload, box_end):
                    if track_type != b"trak":
                        continue
                    for media_type, media_payload, media_end in boxes(track_payload, track_end):
                        if media_type != b"mdia":
                            continue
                        for child_type, child_payload, _ in boxes(media_payload, media_end):
                            if child_type != b"hdlr":
                                continue
                            # hdlr: version/flags (4), pre_defined (4), handler_type (4)
                            stream.seek(child_payload + 8)
                            handler = stream.read(4)
                            if handler == b"soun":
                                return True
                            if handler == b"vide":
                                has_video_track = True
                return False if has_video_track else None
    except (OSError, ValueError, struct.error):
        return None
    return None


async def _video_has_audio(path: str) -> bool | None:
    return await asyncio.to_thread(_mp4_has_audio_track, path)


def _upload_media_kind(message: MessageRef, path: str | None = None) -> MediaKind:
    """Preserve GIF bytes; treat silent MP4s exposed as animations as videos."""
    raw = message.raw
    if raw is not None:
        if getattr(raw, "video", None):
            return MediaKind.VIDEO
        if getattr(raw, "video_note", None):
            return MediaKind.VIDEO_NOTE
        if getattr(raw, "animation", None):
            if path and os.path.isfile(path) and not _is_gif_payload(path):
                return MediaKind.VIDEO
            return MediaKind.ANIMATION
    if message.kind is MediaKind.ANIMATION and path and os.path.isfile(path):
        return MediaKind.ANIMATION if _is_gif_payload(path) else MediaKind.VIDEO
    return message.kind


def _video_upload_path(path: str) -> tuple[str, str | None]:
    """Give mislabeled MP4 payloads an .mp4 path so Pyrogram uses video/mp4."""
    if os.path.splitext(path)[1].casefold() != ".gif" or _is_gif_payload(path):
        return path, None
    alias = f"{path}.as_video.mp4"
    try:
        if os.path.exists(alias):
            os.remove(alias)
        os.link(path, alias)
    except OSError:
        shutil.copyfile(path, alias)
    return alias, alias


def to_message_ref(message: Message, *, fallback_chat_id: int | None = None) -> MessageRef:
    """Convert a Pyrogram message without assuming its optional chat is present.

    ``get_messages(chat_id, ids)`` already identifies the source chat.  Telegram
    can return a partial Message for an inaccessible/deleted item with
    ``message.chat`` unset, so use that known source rather than crashing the
    whole transfer window.
    """
    chat = getattr(message, "chat", None)
    chat_id = getattr(chat, "id", None) or fallback_chat_id
    if chat_id is None:
        raise ValueError("Telegram returned a message without its source chat")
    media = media_object(message)
    kind = classify_media(message)
    if media is None and getattr(message, "web_page_preview", None) is not None:
        # A link preview is still a text post, not downloadable media.
        kind = MediaKind.NONE
    file_size = int(getattr(media, "file_size", 0) or 0)
    username = getattr(chat, "username", None)
    try:
        link = message.link
    except Exception:
        link = None
    if not link:
        link = message_link(chat_id, message.id, username)
    thumbs = getattr(media, "thumbs", None) or []
    return MessageRef(
        chat_id=chat_id,
        message_id=message.id,
        kind=kind,
        text=message.text,
        text_entities=message.entities,
        caption=message.caption,
        caption_entities=message.caption_entities,
        date=message.date,
        media_group_id=message.media_group_id,
        reply_to_message_id=message.reply_to_message_id,
        has_protected_content=bool(message.has_protected_content),
        file_size=file_size,
        file_name=getattr(media, "file_name", None),
        link=link or "",
        is_service=message.service is not None,
        has_media=(
            media is not None
            or (message.media is not None and message.web_page_preview is None)
            or message.poll is not None
        ) and message.service is None,
        raw=message,
        username=username,
        has_thumbnail=bool(thumbs or getattr(getattr(message, "video", None), "cover", None)),
    )


class PyrogramGateway:
    # Refresh the dialog list often so newly joined or promoted chats appear
    # quickly, while keeping the expensive role checks warm briefly.
    CHAT_LIST_CACHE_SECONDS = 15.0
    ADMIN_ROLE_CACHE_SECONDS = 60.0

    def __init__(self, client: pyrogram.Client, account_id: str, settings: Settings):
        self.client = client
        self.account_id = account_id
        self.settings = settings
        self._admin_cache: dict[int, tuple[float, bool, bool]] = {}
        self._chat_list_cache: dict[
            tuple[str, int | None], tuple[float, list[ChatInfo]]
        ] = {}
        self._metadata_lock = asyncio.Lock()
        self._metadata_request_at = 0.0
        self._metadata_request_interval = max(
            0.0, float(settings.metadata_request_interval)
        )
        self._metadata_requests_since_floodwait = 0

    async def start(self) -> None:
        if not self.client.is_connected:
            await self.client.start()

    async def stop(self) -> None:
        if self.client.is_connected:
            await self.client.stop()

    def _confine_media_path(self, path: str) -> str:
        """Reject media paths outside DOWNLOAD_DIR before Pyrogram writes them."""
        root = os.path.realpath(self.settings.download_dir)
        resolved = os.path.realpath(path)
        try:
            inside = os.path.commonpath((root, resolved)) == root
        except ValueError:
            inside = False
        if not inside or resolved == root:
            raise PermanentError("Media files must be stored inside the pyro-forward project folder")
        return resolved

    def _finalize_media_download(self, result: str | None, path: str) -> str | None:
        if not result:
            return None
        target = self._confine_media_path(path)
        try:
            source = self._confine_media_path(result)
        except PermanentError:
            # Pyrogram should honor the explicit project path. If a future
            # library version returns another location, remove this download
            # immediately instead of leaving a media copy in OS temp storage.
            try:
                if os.path.isfile(result):
                    os.remove(result)
            except OSError:
                log.exception("could not remove out-of-workspace media download")
            raise
        if os.path.abspath(source) != os.path.abspath(target):
            os.makedirs(os.path.dirname(target), exist_ok=True)
            shutil.move(source, target)
        return target

    async def resolve_chat(self, reference: str | int) -> ChatInfo:
        # Text-entry flows naturally produce strings; normalize numeric peer IDs
        # so the uncached-ID dialog lookup below is used for those inputs too.
        if isinstance(reference, str):
            candidate = reference.strip()
            if candidate and candidate.lstrip("-").isdigit():
                reference = int(candidate)
            else:
                reference = candidate
        try:
            chat = await self.client.get_chat(reference)
        except (errors.UsernameInvalid, errors.UsernameNotOccupied, errors.PeerIdInvalid, ValueError) as exc:
            if isinstance(reference, str) and (
                reference.startswith("+") or "joinchat" in reference
            ):
                try:
                    chat = await self.client.join_chat(reference)
                except errors.UserAlreadyParticipant:
                    chat = None
                    try:
                        from pyrogram.raw.functions.messages import CheckChatInvite
                        from pyrogram.raw.types import ChatInviteAlready
                        from pyrogram.types import Chat
                        match = getattr(self.client, "INVITE_LINK_RE", None)
                        invite_match = match.match(str(reference)) if match else None
                        if invite_match:
                            res = await self.client.invoke(CheckChatInvite(hash=invite_match.group(1)))
                            if isinstance(res, ChatInviteAlready):
                                chat = Chat._parse_chat(self.client, res.chat)
                    except Exception:
                        chat = None
                    if chat is None:
                        raise PermanentError("Cannot resolve this invite link")
                except Exception as join_exc:
                    raise PermanentError("Cannot resolve this chat or invite link") from join_exc
            elif isinstance(reference, int):
                # A new in-memory Pyrofork client has no peer cache.  Numeric
                # IDs for private/non-username chats therefore fail until the
                # dialog is seen once.  Scan dialogs only in this exceptional
                # startup path; ordinary calls remain a single get_chat RPC.
                chat = None
                try:
                    async for dialog in self.client.get_dialogs():
                        candidate = getattr(dialog, "chat", None)
                        if candidate and int(getattr(candidate, "id", 0)) == reference:
                            chat = candidate
                            break
                except Exception as dialog_exc:
                    self._raise_translated(dialog_exc, operation="resolve chat dialogs")
                    raise
                if chat is None:
                    raise PermanentError("Cannot resolve this chat") from exc
            else:
                raise PermanentError("Cannot resolve this chat") from exc
        except Exception as exc:
            self._raise_translated(exc, operation="resolve chat")
            raise
        return await self._chat_info(chat)

    async def ensure_source_member(self, chat_id: int) -> None:
        if chat_id >= 0:
            try:
                chat = await self.client.get_chat(chat_id)
                chat_type = getattr(getattr(chat, "type", None), "value", None) or str(getattr(chat, "type", ""))
                is_bot = bool(
                    getattr(chat, "is_bot", False)
                    or chat_type == "bot"
                    or (getattr(chat, "username", "") or "").casefold().endswith("bot")
                )
                if is_bot:
                    return
            except Exception:
                pass
            raise SourceAccessError("The source must be a channel, group, or bot.")
        try:
            member = await self.client.get_chat_member(chat_id, "me")
        except (errors.UserNotParticipant, errors.ChannelPrivate, errors.UserBannedInChannel) as exc:
            raise SourceAccessError(
                "Your linked account is not a member of this source, or cannot access it. "
                "Join the source with that account, then try again."
            ) from exc
        except Exception as exc:
            self._raise_translated(exc, operation="resolve chat")
            raise
        status = getattr(getattr(member, "status", None), "value", getattr(member, "status", None))
        if status in {"owner", "administrator", "member"}:
            return
        if status == "restricted" and getattr(member, "is_member", False):
            return
        raise SourceAccessError("Your linked account is not a member of this source. Join it, then try again.")

    async def ensure_destination_sendable(self, chat_id: int) -> None:
        """Check quick-command destinations without sending a probe message."""
        try:
            chat = await self.client.get_chat(chat_id)
            chat_type = getattr(getattr(chat, "type", None), "value", getattr(chat, "type", None))
            if chat_type == "private":
                return
            if chat_type not in {"channel", "supergroup", "group", "forum", "monoforum"}:
                raise PermanentError("Choose a destination user, group, or channel that accepts uploads.")
            member = await self.client.get_chat_member(chat_id, "me")
            status = getattr(getattr(member, "status", None), "value", getattr(member, "status", None))
            if status == "owner":
                return
            if chat_type == "channel":
                if status == "administrator" and getattr(getattr(member, "privileges", None), "can_post_messages", False):
                    return
                raise PermanentError("Your linked account needs permission to post in this destination channel.")
            if status == "administrator":
                return
            if status not in {"member", "restricted"} or (
                status == "restricted" and not getattr(member, "is_member", False)
            ):
                raise PermanentError("Your linked account must join the destination before uploading there.")
            for permissions in (getattr(chat, "permissions", None), getattr(member, "permissions", None)):
                if permissions is not None and any(getattr(permissions, name, None) is False for name in (
                    "can_send_messages", "can_send_media_messages",
                )):
                    raise PermanentError("Your linked account cannot send messages or media in this destination.")
        except PermanentError:
            raise
        except (errors.UserNotParticipant, errors.ChannelPrivate, errors.UserBannedInChannel) as exc:
            raise PermanentError("Your linked account cannot access or upload to this destination.") from exc
        except Exception as exc:
            self._raise_translated(exc, operation="check destination sendability")
            raise

    async def _chat_info(self, chat: Any, *, check_admin: bool = False) -> ChatInfo:
        chat_type = getattr(getattr(chat, "type", None), "value", None) or str(
            getattr(chat, "type", "channel")
        )
        if getattr(chat, "is_bot", False) or (getattr(chat, "username", "") or "").casefold().endswith("bot"):
            chat_type = "bot"
        is_owner = bool(getattr(chat, "is_creator", False))
        is_admin = is_owner
        chat_id = int(chat.id)
        if check_admin and chat_type in {"channel", "supergroup", "group", "forum", "monoforum"}:
            cached = self._admin_cache.get(chat_id)
            if cached and time.monotonic() - cached[0] < self.ADMIN_ROLE_CACHE_SECONDS:
                _, is_owner, is_admin = cached
            elif not is_owner:
                try:
                    member = await self.client.get_chat_member(chat.id, "me")
                    raw_status = getattr(member, "status", "")
                    status = str(getattr(raw_status, "value", raw_status)).casefold().split(".")[-1]
                    is_owner = status in {"owner", "creator"}
                    is_admin = status in {"owner", "creator", "administrator", "admin"}
                    self._admin_cache[chat_id] = (time.monotonic(), is_owner, is_admin)
                except Exception:
                    pass
            else:
                self._admin_cache[chat_id] = (time.monotonic(), True, True)
        can_send = chat_type not in {"private", "bot"}
        title = chat.title
        if not title:
            first_name = getattr(chat, "first_name", "") or ""
            last_name = getattr(chat, "last_name", "") or ""
            full = f"{first_name} {last_name}".strip()
            title = full or getattr(chat, "username", None) or str(chat.id)
        return ChatInfo(
            chat_id=chat.id,
            title=title,
            username=getattr(chat, "username", None),
            chat_type=chat_type,
            is_owner=is_owner,
            is_admin=is_admin,
            can_send=can_send,
        )

    async def list_sendable_chats(self, limit: int = 100) -> list[ChatInfo]:
        return await self._list_chats(limit, admin_only=False)

    async def list_admin_chats(self, limit: int | None = 100) -> list[ChatInfo]:
        return await self._list_chats(limit, admin_only=True)

    async def _list_chats(self, limit: int | None, admin_only: bool) -> list[ChatInfo]:
        mode = "admin" if admin_only else "sendable"
        cache_key = (mode, limit)
        cached = self._chat_list_cache.get(cache_key)
        if cached and time.monotonic() - cached[0] < self.CHAT_LIST_CACHE_SECONDS:
            log.info(
                "chat browser cache hit: type=%s count=%s",
                mode,
                len(cached[1]),
            )
            return list(cached[1])

        started = time.monotonic()
        chats: list[ChatInfo] = []
        seen: set[int] = set()
        if limit is not None and limit <= 0:
            return chats

        def is_supported_chat(chat: Any) -> bool:
            chat_type = getattr(getattr(chat, "type", None), "value", None) or ""
            return chat_type in {
                "channel", "supergroup", "group", "forum", "monoforum"
            }

        def is_new_chat(chat: Any) -> bool:
            chat_id = int(chat.id)
            if chat_id in seen:
                return False
            seen.add(chat_id)
            return True

        async def inspect_admin_batch(batch: list[Any]) -> None:
            # Limit membership lookups to a small concurrent batch to avoid burst
            # FloodWaits on the user account during the chat browser scan.
            semaphore = asyncio.Semaphore(8)

            async def inspect(chat: Any) -> ChatInfo:
                if bool(getattr(chat, "is_creator", False)):
                    return await self._chat_info(chat, check_admin=True)
                async with semaphore:
                    return await self._chat_info(chat, check_admin=True)

            # gather preserves dialog order, so pages stay stable while the
            # membership lookups run concurrently.
            infos = await asyncio.gather(*(inspect(chat) for chat in batch))
            for info in infos:
                if info.sendable and (info.is_owner or info.is_admin):
                    chats.append(info)

        try:
            # Pyrogram's default limit=0 scans the complete dialog list. A
            # bounded 500-dialog scan hid older groups/channels the account
            # owns or administers, so stop only after collecting the requested
            # number of matching chats.
            if not admin_only:
                async for dialog in self.client.get_dialogs():
                    chat = dialog.chat
                    if not is_supported_chat(chat) or not is_new_chat(chat):
                        continue
                    info = await self._chat_info(chat, check_admin=False)
                    if info.sendable:
                        chats.append(info)
                    if limit is not None and len(chats) >= limit:
                        break
            else:
                # Resolve administrator membership concurrently in small batches.
                # The old one-request-per-chat loop made the browser crawl for
                # accounts with many groups and channels.
                batch: list[Any] = []

                async for dialog in self.client.get_dialogs():
                    chat = dialog.chat
                    if not is_supported_chat(chat) or not is_new_chat(chat):
                        continue
                    batch.append(chat)
                    if len(batch) >= 48:
                        await inspect_admin_batch(batch)
                        batch = []
                        if limit is not None and len(chats) >= limit:
                            break
                if batch and (limit is None or len(chats) < limit):
                    await inspect_admin_batch(batch)
        except Exception as exc:
            self._raise_translated(exc)
        if limit is not None:
            chats = chats[:limit]
        self._chat_list_cache[cache_key] = (time.monotonic(), list(chats))
        log.info(
            "chat browser loaded: type=%s count=%s duration=%.1fs",
            mode,
            len(chats),
            max(0.0, time.monotonic() - started),
        )
        return chats

    async def get_latest_message_id(self, chat_id: int) -> int:
        try:
            async for message in self.client.get_chat_history(chat_id, limit=1):
                returned_chat_id = getattr(getattr(message, "chat", None), "id", None)
                if returned_chat_id is not None and int(returned_chat_id) != int(chat_id):
                    raise PermanentError(
                        "Telegram returned the latest message for an unexpected chat"
                    )
                return message.id
        except Exception as exc:
            self._raise_translated(exc, operation="get latest message id")
        return 0

    async def get_recent_messages(self, chat_id: int, limit: int) -> list[MessageRef]:
        messages: list[MessageRef] = []
        try:
            async for message in self.client.get_chat_history(chat_id, limit=limit):
                messages.append(to_message_ref(message))
        except Exception as exc:
            self._raise_translated(exc)
        messages.reverse()
        return messages

    async def get_messages(self, chat_id: int, message_ids: list[int]) -> list[MessageRef]:
        if not message_ids:
            return []
        async with self._metadata_lock:
            remaining = self._metadata_request_interval - (
                time.monotonic() - self._metadata_request_at
            )
            if remaining > 0:
                await asyncio.sleep(remaining)
            try:
                result = await self.client.get_messages(chat_id, message_ids)
            except (errors.FloodWait, errors.FloodPremiumWait) as exc:
                seconds = int(getattr(exc, "value", 1) or 1)
                base_interval = max(
                    0.0, float(self.settings.metadata_request_interval)
                )
                # Repeated GetMessages FloodWaits came back even with a 2.8s
                # gap. Keep the account quiet for at least the server's
                # requested wait before issuing another metadata batch.
                self._metadata_request_interval = min(
                    60.0,
                    max(self._metadata_request_interval, base_interval, seconds),
                )
                self._metadata_requests_since_floodwait = 0
                log.warning(
                    "GetMessages rate limited; increasing metadata pacing to %.1fs",
                    self._metadata_request_interval,
                    extra={"seconds": seconds, "batch_size": len(message_ids)},
                )
                self._raise_translated(exc, operation="get messages batch")
                return []
            except Exception as exc:
                self._raise_translated(exc, operation="get messages batch")
                return []
            finally:
                self._metadata_request_at = time.monotonic()
            if self._metadata_request_interval > self.settings.metadata_request_interval:
                self._metadata_requests_since_floodwait += 1
                if self._metadata_requests_since_floodwait >= 6:
                    self._metadata_request_interval = max(
                        self.settings.metadata_request_interval,
                        self._metadata_request_interval * 0.75,
                    )
                    self._metadata_requests_since_floodwait = 0
        if result is None:
            return []
        if isinstance(result, Message):
            result = [result]
        refs = [
            to_message_ref(message, fallback_chat_id=chat_id)
            for message in result
            if message is not None
        ]
        # Pyrogram's generic messages.GetMessages request for private/basic
        # chats is keyed by message IDs rather than a peer. Telegram can return
        # same-ID messages from other dialogs in that response. Treat the
        # requested peer as authoritative and never expose those messages to
        # the transfer engine.
        foreign = [ref for ref in refs if int(ref.chat_id) != int(chat_id)]
        if foreign:
            log.warning(
                "discarded messages returned for a different chat",
                extra={
                    "requested_chat_id": int(chat_id),
                    "returned_chat_ids": sorted({int(ref.chat_id) for ref in foreign}),
                    "discarded_message_ids": [int(ref.message_id) for ref in foreign[:20]],
                },
            )
            refs = [ref for ref in refs if int(ref.chat_id) == int(chat_id)]
        # GetMessages may return MessageEmpty placeholders for IDs that don't
        # exist in this peer (IDs in private dialogs can overlap). They're not
        # user posts and should not inflate the content-filtered count.
        refs = [
            ref for ref in refs
            if ref.is_service or ref.has_media or bool(ref.text or ref.caption)
        ]
        refs.sort(key=lambda item: item.message_id)
        return refs

    async def get_messages_in_range(self, chat_id: int, start_id: int, end_id: int) -> list[MessageRef]:
        """Read a range by explicit IDs, keeping every lookup peer-scoped.

        This matches the links collected by /batch and avoids GetHistory's
        pagination edge cases for short or old ranges. ``get_messages`` also
        discards responses whose chat does not match the requested peer.
        """
        if start_id < 1 or end_id < start_id:
            return []
        refs: list[MessageRef] = []
        for batch_start in range(start_id, end_id + 1, 200):
            batch_end = min(end_id, batch_start + 199)
            refs.extend(await self.get_messages(chat_id, list(range(batch_start, batch_end + 1))))
        refs.sort(key=lambda item: item.message_id)
        return refs

    async def get_message(self, chat_id: int, message_id: int) -> MessageRef | None:
        messages = await self.get_messages(chat_id, [message_id])
        return messages[0] if messages else None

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
        try:
            kwargs: dict[str, Any] = {
                "drop_author": hide_header,
                "remove_caption": remove_caption,
            }
            if reply_to_message_id:
                kwargs["reply_to_message_id"] = reply_to_message_id
            result = await self.client.forward_messages(
                dest_chat_id, source_chat_id, message_ids, **kwargs
            )
            if result is None:
                return []
            if isinstance(result, Message):
                result = [result]
            return [message.id for message in result]
        except errors.ChatForwardsRestricted as exc:
            raise NonCopyableError("Destination forbids forwarded content") from exc
        except Exception as exc:
            self._raise_translated(exc, operation="forward messages")
            raise

    async def copy_messages(
        self,
        source_chat_id: int,
        dest_chat_id: int,
        messages: list[MessageRef],
        captions: list[CaptionResult] | None,
        *,
        reply_to_message_id: int | None = None,
    ) -> list[int]:
        if not messages:
            return []
        try:
            if len(messages) > 1:
                caption_values: list[str | None] | None = None
                parse_mode = None
                if captions is not None:
                    caption_values = [result.text for result in captions]
                    if any(result.parse_mode == "html" for result in captions):
                        parse_mode = enums.ParseMode.HTML
                kwargs: dict[str, Any] = {}
                if caption_values is not None:
                    kwargs["captions"] = caption_values
                if parse_mode:
                    kwargs["parse_mode"] = parse_mode
                if reply_to_message_id:
                    kwargs["reply_to_message_id"] = reply_to_message_id
                result = await self.client.copy_media_group(
                    dest_chat_id,
                    source_chat_id,
                    messages[0].message_id,
                    **kwargs,
                )
                return [message.id for message in result or []]
            result = captions[0] if captions else None
            kwargs = {}
            if result is None:
                caption = None
                parse_mode = None
                entities = None
            elif result.text is None:
                caption = ""
                parse_mode = None
                entities = None
            else:
                caption = result.text
                parse_mode = (
                    enums.ParseMode.HTML if result.parse_mode == "html" else None
                )
                entities = result.entities
            if reply_to_message_id:
                kwargs["reply_to_message_id"] = reply_to_message_id
            message = await self.client.copy_message(
                dest_chat_id,
                source_chat_id,
                messages[0].message_id,
                caption=caption,
                parse_mode=parse_mode,
                caption_entities=entities,
                **kwargs,
            )
            return [message.id] if message else []
        except errors.ChatForwardsRestricted as exc:
            raise NonCopyableError("Source chat protects its content from copying") from exc
        except Exception as exc:
            self._raise_translated(exc, operation="copy message")
            raise

    def partial_download_bytes(self, path: str) -> int:
        return partial_download_bytes(self.client, self._confine_media_path(path))

    def discard_download_state(self, path: str) -> None:
        discard_download_state(self.client, self._confine_media_path(path))

    async def _native_download_media(self, source: Any, path: str, *, progress: Any = None) -> Any:
        """Serialize Pyrofork's per-call media authorization fallback.

        The custom parallel downloader already shares one authorized media
        pool. Small files and CDN fallbacks use Pyrofork directly, where
        simultaneous calls can race auth.ImportAuthorization. Share the
        download manager's authorization lock too, so native CDN fallback
        cannot race the parallel pool while both authorize the same DC.
        """
        async def download(progress_callback=progress):
            kwargs = {"file_name": path}
            if progress_callback is not None:
                kwargs["progress"] = progress_callback
            return await self.client.download_media(source, **kwargs)

        native_lock = getattr(self.client, "native_download_lock", None)
        if native_lock is None:
            return await download()

        async with native_lock:
            file_id = source if isinstance(source, str) else getattr(media_object(source), "file_id", None)
            try:
                file_dc = FileId.decode(file_id).dc_id if file_id else None
                home_dc = await self.client.storage.dc_id() if file_dc is not None else None
            except Exception:
                file_dc = home_dc = None
            manager = getattr(self.client, "download_sessions", None)
            auth_lock = getattr(manager, "authorization_lock", None)
            if auth_lock is not None and file_dc is not None and file_dc != home_dc:
                await auth_lock.acquire()
                lock_held = True

                def release_authorization_lock():
                    nonlocal lock_held
                    if lock_held:
                        lock_held = False
                        auth_lock.release()

                async def native_progress(current, total, *args):
                    # Reaching the first progress callback means Pyrofork has
                    # completed the foreign-DC auth import and fetched a chunk.
                    release_authorization_lock()
                    if progress is not None:
                        result = progress(current, total, *args)
                        if inspect.isawaitable(result):
                            await result

                async def release_if_stalled():
                    # Do not let a stalled native GetFile hold up every other
                    # foreign-DC pool indefinitely. Normal auth completes well
                    # before this bounded guard.
                    await asyncio.sleep(25)
                    release_authorization_lock()

                guard = asyncio.create_task(release_if_stalled())
                try:
                    return await download(native_progress)
                finally:
                    guard.cancel()
                    await asyncio.gather(guard, return_exceptions=True)
                    release_authorization_lock()
            return await download()

    async def download_media(
        self,
        message: MessageRef,
        path: str,
        *,
        progress: Any = None,
        parallel: bool = True,
    ) -> str:
        path = self._confine_media_path(path)
        raw = message.raw
        if raw is None:
            raise PermanentError("Pyrogram message object is missing")
        os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
        media = media_object(raw)
        file_id = getattr(media, "file_id", None)
        if (
            parallel
            and file_id
            and message.file_size >= self.settings.download_parallel_min_file_size
            and message.file_size > 0
        ):
            try:
                return await parallel_download(
                    self.client,
                    file_id,
                    message.file_size,
                    path,
                    workers=self.settings.download_parallel_workers,
                    stall_timeout=self.settings.chunk_stall_timeout,
                    speculative_retries=self.settings.download_speculative_retries,
                    straggler_delay=self.settings.download_straggler_delay,
                    recovery_retry_delay=self.settings.download_recovery_retry_delay,
                    progress=progress,
                    message_id=message.message_id,
                )
            except CDNDownloadRequired:
                log.info(
                    "Using serialized native CDN download: msg=%s",
                    message.message_id,
                )
                try:
                    result = await self._native_download_media(
                        raw, path, progress=progress
                    )
                except Exception as exc:
                    self._raise_translated(exc, operation="CDN media download")
                    raise
                finalized = self._finalize_media_download(result, path)
                if not finalized:
                    raise TransientError("Pyrogram returned no downloaded file")
                return finalized
            except ParallelUnavailable as exc:
                raise TransientError(
                    f"Parallel download could not start: {exc}"
                ) from exc
            except (errors.Timeout, asyncio.TimeoutError, TimeoutError) as exc:
                # If the pooled GetFile path returned no bytes before its RPC
                # timeout, try Pyrofork's native media session once. It uses
                # the account's standard download implementation and can
                # recover when a custom pooled media connection is unresponsive.
                log.warning(
                    "Parallel download timed out before receiving data; falling back to native download: msg=%s",
                    message.message_id,
                )
                self.discard_download_state(path)
                try:
                    os.remove(path)
                except FileNotFoundError:
                    pass
                try:
                    result = await self._native_download_media(
                        raw, path, progress=progress
                    )
                except Exception as fallback_exc:
                    self._raise_translated(
                        fallback_exc, operation="native fallback after parallel timeout"
                    )
                    raise
                finalized = self._finalize_media_download(result, path)
                if not finalized:
                    raise TransientError("Native fallback returned no downloaded file") from exc
                return finalized
            except Exception as exc:
                self._raise_translated(exc)
                raise
        try:
            result = await self._native_download_media(raw, path, progress=progress)
        except Exception as exc:
            self._raise_translated(exc)
            raise
        if not result:
            raise TransientError("Pyrogram returned no downloaded file")
        finalized = self._finalize_media_download(result, path)
        if not finalized:
            raise TransientError("Pyrogram returned no downloaded file")
        return finalized

    async def _download_thumbnail_image(
        self, file_id: str, path: str, file_size: int | None = None
    ) -> str | None:
        path = self._confine_media_path(path)
        candidate = f"{path}.source"
        try:
            if file_size and file_size > 0:
                # Reuse the shared, per-DC download sessions for thumbnails.
                # Pyrofork's native path exports a fresh authorization for each
                # thumbnail and can trigger long auth.ExportAuthorization waits.
                result = await parallel_download(
                    self.client,
                    file_id,
                    file_size,
                    candidate,
                    workers=min(4, self.settings.download_parallel_workers),
                    stall_timeout=self.settings.chunk_stall_timeout,
                )
            else:
                result = await self._native_download_media(file_id, candidate)
            downloaded = self._finalize_media_download(result, candidate)
            if downloaded:
                thumbnail = await render_thumbnail(downloaded, path)
                if thumbnail and await is_blank_thumbnail(thumbnail):
                    log.warning("Rejected blank source thumbnail; random-frame fallback will be used")
                    return None
                return thumbnail
        except CDNDownloadRequired:
            # Don't start another native auth export just to retrieve a tiny
            # thumbnail. The caller can generate a frame from the local video.
            log.info("Source thumbnail requires CDN authorization; using generated thumbnail fallback")
        except (errors.FloodWait, errors.FloodPremiumWait) as exc:
            wait = int(getattr(exc, "value", 0) or 0)
            log.warning(
                "Source thumbnail download rate limited; using generated fallback (wait=%ss)",
                wait,
            )
        except Exception:
            log.warning("Source thumbnail could not be prepared; trying fallback", exc_info=True)
        finally:
            try:
                os.remove(candidate)
            except FileNotFoundError:
                pass
        return None

    async def download_cover(self, message: MessageRef, path: str) -> str | None:
        video = getattr(message.raw, "video", None)
        cover = getattr(video, "cover", None) if video else None
        file_id = getattr(cover, "file_id", None)
        if not file_id:
            return None
        return await self._download_thumbnail_image(
            file_id, path, getattr(cover, "file_size", None)
        )

    async def download_thumbnail(self, message: MessageRef, path: str) -> str | None:
        media = media_object(message.raw)
        thumbs = getattr(media, "thumbs", None) or []
        usable = [thumb for thumb in thumbs if getattr(thumb, "file_id", None)]
        usable.sort(key=lambda thumb: (getattr(thumb, "width", 0) or 0) * (getattr(thumb, "height", 0) or 0))
        for thumb in reversed(usable):
            result = await self._download_thumbnail_image(
                thumb.file_id, path, getattr(thumb, "file_size", None)
            )
            if result:
                return result
        return None

    async def generate_thumbnail(self, video_path: str, path: str) -> str | None:
        video_path = self._confine_media_path(video_path)
        path = self._confine_media_path(path)
        result = await render_thumbnail(video_path, path)
        if result:
            log.info("Generated first-frame thumbnail")
        return result

    async def generate_best_thumbnail(
        self, video_path: str, path: str, duration: float
    ) -> str | None:
        video_path = self._confine_media_path(video_path)
        path = self._confine_media_path(path)
        result = await render_best_thumbnail(video_path, path, duration)
        if result:
            log.info("Generated sharpest sampled-frame thumbnail")
        return result

    async def _send_typed_video(
        self,
        dest_chat_id: int,
        path: str,
        *,
        file_name: str,
        duration: int,
        width: int,
        height: int,
        caption: CaptionResult,
        thumb_path: str | None,
        reply_to_message_id: int | None,
        progress: Any,
        has_audio: bool | None,
    ) -> Message | None:
        """Upload a source video with Telegram's silent-video override.

        The nosound_video upload flag explicitly tells Telegram to keep silent
        video payloads as videos instead of adding DocumentAttributeAnimated.
        """
        peer = await self.client.resolve_peer(dest_chat_id)
        uploaded_thumb = None
        if thumb_path and os.path.isfile(thumb_path):
            thumb_size = os.path.getsize(thumb_path)
            if 0 < thumb_size < 200 * 1024:
                uploaded_thumb = await self.client.save_file(thumb_path)
            else:
                log.warning(
                    "Skipping invalid thumbnail for source video: %s bytes",
                    thumb_size,
                )

        uploaded = await self.client.save_file(path, progress=progress)
        media = pyro_raw.types.InputMediaUploadedDocument(
            file=uploaded,
            thumb=uploaded_thumb,
            mime_type="video/mp4",
            # Apply to every source video so unknown/no-audio metadata cannot
            # make Telegram infer an animation. For videos with audio Telegram
            # still stores the original audio tracks as part of the file.
            nosound_video=True,
            attributes=[
                pyro_raw.types.DocumentAttributeVideo(
                    supports_streaming=True,
                    duration=duration,
                    w=width,
                    h=height,
                    nosound=True if has_audio is False else None,
                ),
                pyro_raw.types.DocumentAttributeFilename(file_name=file_name),
            ],
        )
        reply_to = await utils.get_reply_to(
            client=self.client,
            chat_id=dest_chat_id,
            reply_to_message_id=reply_to_message_id,
        )
        caption_entities = await utils.parse_text_entities(
            self.client,
            caption.text or "",
            enums.ParseMode.HTML if caption.parse_mode == "html" else None,
            caption.entities,
        )

        while True:
            try:
                response = await self.client.invoke(
                    pyro_raw.functions.messages.SendMedia(
                        peer=peer,
                        media=media,
                        reply_to=reply_to,
                        random_id=self.client.rnd_id(),
                        **caption_entities,
                    )
                )
            except errors.FilePartMissing as exc:
                await self.client.save_file(
                    path, file_id=uploaded.id, file_part=exc.value
                )
            else:
                break

        for update in response.updates:
            if isinstance(
                update,
                (
                    pyro_raw.types.UpdateNewMessage,
                    pyro_raw.types.UpdateNewChannelMessage,
                    pyro_raw.types.UpdateNewScheduledMessage,
                    pyro_raw.types.UpdateBotNewBusinessMessage,
                ),
            ):
                return await Message._parse(
                    self.client,
                    update.message,
                    {item.id: item for item in response.users},
                    {item.id: item for item in response.chats},
                    is_scheduled=isinstance(
                        update, pyro_raw.types.UpdateNewScheduledMessage
                    ),
                )
        return None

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
    ) -> int:
        parse_mode = enums.ParseMode.HTML if caption.parse_mode == "html" else None
        common: dict[str, Any] = {
            "caption": caption.text or "",
            "parse_mode": parse_mode,
            "caption_entities": caption.entities,
            "reply_to_message_id": reply_to_message_id,
            "progress": progress,
        }
        raw = message.raw
        media_kind = _upload_media_kind(message, path)
        try:
            # Only a Telegram animation/document that is actually a GIF should
            # be sent via send_animation. File suffixes and MIME metadata on a
            # typed video are not reliable and can silently change its type.
            is_gif = media_kind is MediaKind.ANIMATION and (
                not os.path.isfile(path) or _is_gif_payload(path)
            )

            if is_gif:
                animation = getattr(raw, "animation", None) or getattr(raw, "document", None) or getattr(raw, "video", None)
                file_name = message.file_name or os.path.basename(path)
                if not file_name.casefold().endswith((".mp4", ".gif")):
                    file_name = f"{os.path.splitext(file_name)[0]}.mp4" if path.casefold().endswith(".mp4") else f"{os.path.splitext(file_name)[0]}.gif"
                result = await self.client.send_animation(
                    dest_chat_id,
                    path,
                    duration=getattr(animation, "duration", 0) or 0,
                    width=getattr(animation, "width", 0) or 0,
                    height=getattr(animation, "height", 0) or 0,
                    file_name=file_name,
                    **common,
                )
            elif media_kind is MediaKind.PHOTO:
                result = await self.client.send_photo(dest_chat_id, path, **common)
            elif media_kind is MediaKind.VIDEO:
                video = getattr(raw, "video", None) or getattr(raw, "animation", None)
                video_file_name = message.file_name
                if video_file_name and video_file_name.casefold().endswith(".gif"):
                    video_file_name = f"{os.path.splitext(video_file_name)[0]}.mp4"
                video_path, cleanup_video_path = _video_upload_path(path)
                log.info(
                    "uploading source video via typed video document: msg=%s file=%s",
                    message.message_id,
                    os.path.basename(video_path),
                )
                try:
                    has_audio = await _video_has_audio(video_path)
                    if has_audio is False:
                        log.info(
                            "marking silent source video in Telegram attributes: msg=%s",
                            message.message_id,
                        )
                    result = await self._send_typed_video(
                        dest_chat_id,
                        video_path,
                        file_name=video_file_name or os.path.basename(video_path),
                        duration=getattr(video, "duration", 0) or 0,
                        width=getattr(video, "width", 0) or 0,
                        height=getattr(video, "height", 0) or 0,
                        caption=caption,
                        thumb_path=thumb_path,
                        reply_to_message_id=reply_to_message_id,
                        progress=progress,
                        has_audio=has_audio,
                    )
                finally:
                    if cleanup_video_path:
                        try:
                            os.remove(cleanup_video_path)
                        except FileNotFoundError:
                            pass
                returned_type = (
                    "animation" if getattr(result, "animation", None)
                    else "video" if getattr(result, "video", None)
                    else "other"
                )
                log.info(
                    "source video upload response: msg=%s telegram_type=%s",
                    message.message_id,
                    returned_type,
                )
            elif media_kind is MediaKind.AUDIO:
                audio = getattr(raw, "audio", None)
                result = await self.client.send_audio(
                    dest_chat_id,
                    path,
                    duration=getattr(audio, "duration", 0) or 0,
                    performer=getattr(audio, "performer", None),
                    title=getattr(audio, "title", None),
                    file_name=message.file_name,
                    thumb=thumb_path,
                    **common,
                )
            elif media_kind is MediaKind.VOICE:
                voice = getattr(raw, "voice", None)
                result = await self.client.send_voice(
                    dest_chat_id,
                    path,
                    duration=getattr(voice, "duration", 0) or 0,
                    **common,
                )
            elif media_kind is MediaKind.VIDEO_NOTE:
                note = getattr(raw, "video_note", None)
                result = await self.client.send_video_note(
                    dest_chat_id,
                    path,
                    duration=getattr(note, "duration", 0) or 0,
                    length=getattr(note, "length", 1) or 1,
                    thumb=thumb_path,
                    progress=progress,
                )
            elif media_kind is MediaKind.STICKER:
                result = await self.client.send_sticker(
                    dest_chat_id, path, progress=progress
                )
            else:
                result = await self.client.send_document(
                    dest_chat_id,
                    path,
                    thumb=thumb_path,
                    file_name=message.file_name,
                    force_document=True,
                    **common,
                )
        except Exception as exc:
            self._raise_translated(exc, operation="upload media")
            raise
        if result is None:
            raise TransientError("Telegram returned no message after upload")
        return result.id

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
    ) -> list[int]:
        if len(paths) != len(messages):
            raise PermanentError("Album upload path count does not match message count")
        media: list[Any] = []
        thumbs = thumb_paths or [None] * len(messages)
        kinds = [
            _upload_media_kind(message, path)
            for message, path in zip(messages, paths)
        ]
        for path, message, caption, thumb, kind in zip(
            paths, messages, captions, thumbs, kinds
        ):
            raw = message.raw
            kwargs: dict[str, Any] = {
                "caption": caption.text or "",
                # InputMedia objects carry their own parse mode.  Do not make
                # the entire album HTML merely because one source caption has
                # entities: another plain caption may legitimately contain
                # literal angle brackets.
                "parse_mode": (
                    enums.ParseMode.HTML if caption.parse_mode == "html" else None
                ),
                "caption_entities": caption.entities,
            }
            if kind is MediaKind.PHOTO:
                media.append(InputMediaPhoto(path, **kwargs))
            elif kind is MediaKind.VIDEO:
                video = getattr(raw, "video", None)
                video_file_name = message.file_name
                if video_file_name and video_file_name.casefold().endswith(".gif"):
                    video_file_name = f"{os.path.splitext(video_file_name)[0]}.mp4"
                media.append(
                    InputMediaVideo(
                        path,
                        # Telegram's SendMultiMedia endpoint rejects some
                        # uploaded video thumbnails with MEDIA_EMPTY. Keep
                        # album payloads portable; standalone videos still
                        # use the selected source/generated thumbnail.
                        thumb=None,
                        width=getattr(video, "width", 0) or 0,
                        height=getattr(video, "height", 0) or 0,
                        duration=getattr(video, "duration", 0) or 0,
                        file_name=video_file_name,
                        **kwargs,
                    )
                )
            elif kind is MediaKind.ANIMATION:
                animation = getattr(raw, "animation", None) or getattr(raw, "document", None) or getattr(raw, "video", None)
                media.append(
                    InputMediaAnimation(
                        path,
                        width=getattr(animation, "width", 0) or 0,
                        height=getattr(animation, "height", 0) or 0,
                        duration=getattr(animation, "duration", 0) or 0,
                        **kwargs,
                    )
                )
            elif kind is MediaKind.AUDIO:
                audio = getattr(raw, "audio", None)
                media.append(
                    InputMediaAudio(
                        path,
                        thumb=thumb,
                        duration=getattr(audio, "duration", 0) or 0,
                        performer=getattr(audio, "performer", None) or "",
                        title=getattr(audio, "title", None) or "",
                        file_name=message.file_name,
                        **kwargs,
                    )
                )
            elif kind in {MediaKind.DOCUMENT, MediaKind.OTHER}:
                media.append(
                    InputMediaDocument(
                        path,
                        thumb=None,
                        file_name=message.file_name,
                        **kwargs,
                    )
                )
            else:
                raise PermanentError(
                    f"{kind.value} cannot be uploaded as part of an album"
                )
        try:
            if any(kind is MediaKind.VIDEO for kind in kinds):
                # Pyrofork's high-level send_media_group marks any video with
                # no audio track as an animation. That makes ordinary silent
                # videos appear as GIFs. Build SendMultiMedia directly so each
                # typed video keeps DocumentAttributeVideo without the
                # Animated attribute, while preserving the album grouping.
                peer = await self.client.resolve_peer(dest_chat_id)
                multi_media = []
                for path, message, caption, thumb_path, kind in zip(
                    paths, messages, captions, thumbs, kinds
                ):
                    if kind is MediaKind.PHOTO:
                        uploaded = await self.client.save_file(
                            path, progress=progress
                        )
                        response = await self.client.invoke(
                            pyro_raw.functions.messages.UploadMedia(
                                peer=peer,
                                media=pyro_raw.types.InputMediaUploadedPhoto(file=uploaded),
                            )
                        )
                        item_media = pyro_raw.types.InputMediaPhoto(
                            id=pyro_raw.types.InputPhoto(
                                id=response.photo.id,
                                access_hash=response.photo.access_hash,
                                file_reference=response.photo.file_reference,
                            )
                        )
                    elif kind is MediaKind.VIDEO:
                        video = (
                            getattr(message.raw, "video", None)
                            or getattr(message.raw, "animation", None)
                        )
                        has_audio = await _video_has_audio(path)
                        uploaded_thumb = None
                        if thumb_path and os.path.isfile(thumb_path):
                            thumb_size = os.path.getsize(thumb_path)
                            if 0 < thumb_size < 200 * 1024:
                                uploaded_thumb = await self.client.save_file(
                                    thumb_path
                                )
                            else:
                                log.warning(
                                    "Skipping invalid album thumbnail for video message %s: %s bytes",
                                    message.message_id,
                                    thumb_size,
                                )
                        log.info(
                            "album video thumbnail %s: msg=%s",
                            "attached" if uploaded_thumb else "missing",
                            message.message_id,
                        )
                        uploaded = await self.client.save_file(
                            path, progress=progress
                        )
                        file_name = message.file_name or os.path.basename(path)
                        if file_name.casefold().endswith(".gif"):
                            file_name = f"{os.path.splitext(file_name)[0]}.mp4"
                        response = await self.client.invoke(
                            pyro_raw.functions.messages.UploadMedia(
                                peer=peer,
                                media=pyro_raw.types.InputMediaUploadedDocument(
                                    file=uploaded,
                                    thumb=uploaded_thumb,
                                    mime_type="video/mp4",
                                    nosound_video=True,
                                    attributes=[
                                        pyro_raw.types.DocumentAttributeVideo(
                                            supports_streaming=True,
                                            duration=getattr(video, "duration", 0) or 0,
                                            w=getattr(video, "width", 0) or 0,
                                            h=getattr(video, "height", 0) or 0,
                                            nosound=True if has_audio is False else None,
                                        ),
                                        pyro_raw.types.DocumentAttributeFilename(file_name=file_name),
                                    ],
                                ),
                            )
                        )
                        item_media = pyro_raw.types.InputMediaDocument(
                            id=pyro_raw.types.InputDocument(
                                id=response.document.id,
                                access_hash=response.document.access_hash,
                                file_reference=response.document.file_reference,
                            )
                        )
                    else:
                        # Video albums may mix photos and videos, but not
                        # arbitrary document payloads.
                        raise PermanentError("Mixed video/document album is not supported")
                    parsed_caption = await utils.parse_text_entities(
                        self.client,
                        caption.text or "",
                        enums.ParseMode.HTML if caption.parse_mode == "html" else None,
                        caption.entities,
                    )
                    multi_media.append(
                        pyro_raw.types.InputSingleMedia(
                            media=item_media,
                            random_id=self.client.rnd_id(),
                            **parsed_caption,
                        )
                    )
                reply_to = await utils.get_reply_to(
                    client=self.client,
                    chat_id=dest_chat_id,
                    reply_to_message_id=reply_to_message_id,
                )
                response = await self.client.invoke(
                    pyro_raw.functions.messages.SendMultiMedia(
                        peer=peer,
                        multi_media=multi_media,
                        reply_to=reply_to,
                    )
                )
                parsed = await utils.parse_messages(
                    self.client,
                    pyro_raw.types.messages.Messages(
                        messages=[
                            update.message
                            for update in response.updates
                            if isinstance(
                                update,
                                (
                                    pyro_raw.types.UpdateNewMessage,
                                    pyro_raw.types.UpdateNewChannelMessage,
                                    pyro_raw.types.UpdateNewScheduledMessage,
                                ),
                            )
                        ],
                        users=response.users,
                        chats=response.chats,
                    ),
                )
                return [message.id for message in parsed or []]
            kwargs = {}
            if reply_to_message_id:
                kwargs["reply_to_message_id"] = reply_to_message_id
            result = await self.client.send_media_group(
                dest_chat_id,
                media,
                progress=progress,
                **kwargs,
            )
        except Exception as exc:
            self._raise_translated(exc, operation="upload media group")
            raise
        return [message.id for message in result or []]

    async def send_text_message(
        self,
        dest_chat_id: int,
        text: str,
        *,
        parse_mode: str | None = None,
        entities: Any = None,
        reply_to_message_id: int | None = None,
    ) -> int:
        try:
            result = await self.client.send_message(
                dest_chat_id,
                text,
                parse_mode=enums.ParseMode.HTML if parse_mode == "html" else None,
                entities=entities,
                reply_to_message_id=reply_to_message_id,
            )
        except Exception as exc:
            self._raise_translated(exc, operation="send text")
            raise
        if result is None:
            raise TransientError("Telegram returned no message after sending text")
        return result.id

    async def edit_message_text(self, chat_id: int, message_id: int, text: str) -> bool:
        try:
            await self.client.edit_message_text(
                chat_id, message_id, text, parse_mode=enums.ParseMode.HTML
            )
            return True
        except errors.MessageNotModified:
            return True
        except Exception as exc:
            self._raise_translated(exc)
            raise

    async def edit_message_caption(
        self, chat_id: int, message_id: int, text: str
    ) -> bool:
        try:
            await self.client.edit_message_caption(
                chat_id, message_id, caption=text, parse_mode=enums.ParseMode.HTML
            )
            return True
        except errors.MessageNotModified:
            return True
        except Exception as exc:
            self._raise_translated(exc)
            raise

    def _raise_translated(self, exc: BaseException, *, operation: str = "") -> None:
        if isinstance(exc, FloodWaitError):
            raise exc
        if isinstance(exc, (errors.FloodWait, errors.FloodPremiumWait)):
            raise FloodWaitError(
                int(getattr(exc, "value", 1) or 1),
                scope="user",
                identity=self.account_id,
                operation=operation,
            ) from exc
        if isinstance(
            exc, (errors.FileReferenceExpired, errors.FileReferenceInvalid, errors.FileReferenceEmpty)
        ):
            raise ExpiredFileReferenceError("Telegram file reference expired") from exc
        if isinstance(exc, errors.ChatForwardsRestricted):
            raise NonCopyableError("Source restricts forwarding") from exc
        if isinstance(exc, PERMANENT_ERRORS):
            raise PermanentError(str(exc)) from exc
        if isinstance(exc, TRANSIENT_ERRORS):
            raise TransientError(str(exc)) from exc
        if isinstance(exc, RPCError):
            code = int(getattr(exc, "code", 0) or 0)
            if code >= 500 or code == 420:
                raise TransientError(str(exc)) from exc
            raise PermanentError(str(exc)) from exc
        raise TransientError(str(exc))
