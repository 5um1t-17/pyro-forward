from __future__ import annotations

import asyncio
import logging
import re
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlsplit

from pyrogram.types import InlineKeyboardMarkup as M

from tgtransfer.bot.icons import button as B

from tgtransfer.bot.state import ConversationState
from tgtransfer.telegram.gateway import FloodWaitError, PermanentError, SourceAccessError
from tgtransfer.telegram.manager import AccountError
from tgtransfer.transfer.captions import (
    quick_caption_flags,
    quick_caption_options,
)
from tgtransfer.transfer.filters import is_transferable
from tgtransfer.transfer.models import (
    CaptionOptions,
    Destination,
    FilterType,
    TransferConfig,
    TransferMode,
    TransferOptions,
    resolve_thumbnail_mode,
)
from tgtransfer.utils import html_escape

log = logging.getLogger("tgtransfer.bot.saved_commands")


@dataclass(frozen=True)
class SourceMessage:
    reference: str | int
    message_id: int


def parse_message_link(value: str) -> SourceMessage:
    value = (value or "").strip().strip("<>()")
    parsed = urlsplit(value if "://" in value else "https://" + value)
    if parsed.scheme not in {"http", "https"} or parsed.hostname not in {
        "t.me", "www.t.me", "telegram.me", "www.telegram.me"
    } or parsed.username or parsed.password or parsed.port:
        raise ValueError("Send a Telegram message link, such as https://t.me/channel/123.")
    parts = parsed.path.strip("/").split("/")
    if parts[0] == "s" and len(parts) == 3:
        parts = parts[1:]
    if parts[0] == "c":
        if len(parts) not in {3, 4} or not all(part.isdigit() for part in parts[1:]):
            raise ValueError("That private-source message link is invalid.")
        reference = -(10**12) - int(parts[1])
    else:
        if len(parts) not in {2, 3} or not re.fullmatch(r"[A-Za-z0-9_]+", parts[0]):
            raise ValueError("Send a link to a specific source message.")
        if not all(part.isdigit() for part in parts[1:]):
            raise ValueError("The source message link must contain a numeric message ID.")
        reference = parts[0]
    message_id = int(parts[-1])
    if message_id < 1:
        raise ValueError("The source message ID must be positive.")
    return SourceMessage(reference, message_id)


def source_message_from_input(message: Any) -> SourceMessage:
    origin = getattr(message, "forward_origin", None)
    chat = getattr(origin, "chat", None) or getattr(origin, "sender_chat", None)
    message_id = getattr(origin, "message_id", None)
    if chat is None:
        return parse_message_link(getattr(message, "text", None) or "")
    if chat is not None and message_id:
        return SourceMessage(int(chat.id), int(message_id))
    if origin is not None or chat is not None:
        raise ValueError("This forward hides its source message. Send the original message link instead.")
    return parse_message_link(getattr(message, "text", None) or "")


class SavedTransferCommands:
    """Input flow for /batch and /dw; no regular-wizard or menu cards."""

    def __init__(self, settings, repos, accounts, engine, sender, conversations):
        self.settings = settings
        self.repos = repos
        self.accounts = accounts
        self.engine = engine
        self.sender = sender
        self.conversations = conversations

    async def _show(self, chat_id: int, message_id: int | None, text: str, keyboard=None,
                    *, new_message: bool = False) -> int | None:
        if not new_message and message_id and await self.sender.edit_message_text(chat_id, message_id, text, reply_markup=keyboard):
            return message_id
        message = await self.sender.send_message(chat_id, text, reply_markup=keyboard)
        if message:
            if not new_message and message_id and message_id != message.id:
                await self.sender.delete_message(chat_id, message_id)
            return message.id
        return None

    async def _account(self, user_id: int) -> str:
        account_id = await self.repos.users.get_active_account(user_id)
        if account_id and await self.repos.accounts.get(user_id, account_id):
            return account_id
        accounts = await self.repos.accounts.list(user_id)
        if not accounts:
            raise ValueError("Link your Telegram account using /accounts first.")
        if len(accounts) != 1:
            raise ValueError("Choose the account to use in /accounts first.")
        account_id = accounts[0]["account_id"]
        await self.repos.users.set_active_account(user_id, account_id)
        return account_id

    async def _source(self, gateway, reference: SourceMessage, *, require_content: bool = False):
        try:
            source = await gateway.resolve_chat(reference.reference)
        except PermanentError as exc:
            raise SourceAccessError(
                "Your linked account cannot access this source. Check the link and join the source first."
            ) from exc
        await gateway.ensure_source_member(source.chat_id)
        item = await gateway.get_message(source.chat_id, reference.message_id)
        if item is None or item.chat_id != source.chat_id or getattr(item.raw, "empty", False):
            raise ValueError("That message is deleted, unavailable, or not from this source.")
        if require_content and not is_transferable(item):
            raise ValueError("That source message contains no transferable text or media.")
        return source

    @staticmethod
    def _error(exc: Exception) -> str:
        if isinstance(exc, FloodWaitError):
            return f"Telegram requires a wait of {exc.seconds}s. Try again after that wait."
        if isinstance(exc, (ValueError, PermanentError, AccountError)):
            return str(exc)[:500]
        if isinstance(exc, asyncio.TimeoutError):
            return "Telegram did not respond in time. Please try again."
        log.error("Saved Messages command failed", exc_info=exc)
        return "Could not start the transfer. Check /status and try again."

    async def begin_batch(self, user_id: int, chat_id: int) -> None:
        previous = self.conversations.get(user_id)
        if previous and (previous.awaiting or previous.name in {"wizard", "login"}):
            await self.sender.send_message(chat_id, "Finish your current setup or use /cancel before /batch.")
            return
        try:
            account_id = await self._account(user_id)
        except Exception as exc:
            await self.sender.send_message(chat_id, html_escape(self._error(exc)))
            return
        card_id = await self._show(chat_id, None,
            "↔ <b>Batch transfer</b>\n\nBy default, files will be uploaded to your Saved Messages.\n"
            "Do you want to use another destination?", self._destination_keyboard())
        if card_id:
            self.conversations.set(user_id, ConversationState(
                "saved_batch", data={"chat_id": chat_id, "user_id": user_id, "account_id": account_id},
                awaiting="batch_destination_choice", card_message_id=card_id,
            ))

    @staticmethod
    def _cancel_keyboard():
        return M([[B("Cancel setup", callback_data="saved:cancel")]])

    @staticmethod
    def _destination_keyboard():
        return M([[B("Yes", callback_data="saved:destination:yes"),
            B("No", callback_data="saved:destination:no")],
            [B("Cancel setup", callback_data="saved:cancel")]])

    async def _ask_start(self, chat_id, state, destination: Destination) -> None:
        card = await self._show(chat_id, state.card_message_id,
            f"↔ <b>Batch → {html_escape(destination.label)}</b>\n\n"
            "Send the <b>start message link</b> from the source, or forward that source message.",
            self._cancel_keyboard(), new_message=True)
        if card:
            state.card_message_id = card
            state.data["destination"] = destination.to_dict()
            state.awaiting = "batch_start"

    @staticmethod
    def _options_keyboard(options: dict[str, Any]):
        captions = options["captions"]
        thumbnail_mode = options["thumbnail_mode"]
        choices = [
            ("preserve", "Keep source; random fallback"),
            ("first_frame", "First frame"),
            ("best_frame", "Random sharp frame"),
        ]
        return M([
            [B(
                f"Keep original caption: {'On' if captions['original'] else 'Off'}",
                callback_data="saved:option:caption:original",
            )],
            [B(
                f"Use saved caption: {'On' if captions['custom'] else 'Off'}",
                callback_data="saved:option:caption:custom",
            )],
            *[[
                B(
                    f"{'✓ ' if mode == thumbnail_mode else ''}{label}",
                    callback_data=f"saved:option:thumbnail:{mode}",
                )
            ] for mode, label in choices],
            [B("Continue", callback_data="saved:continue")],
            [B("Cancel setup", callback_data="saved:cancel")],
        ])

    @staticmethod
    def _batch_filter_keyboard(filter_value: str, prompt_large_files: bool):
        filters = [
            FilterType.EVERYTHING,
            FilterType.MEDIA,
            FilterType.PHOTOS,
            FilterType.VIDEOS,
            FilterType.DOCUMENTS,
            FilterType.TEXT,
        ]
        rows = []
        for index in range(0, len(filters), 2):
            rows.append([
                B(
                    f"{'✓ ' if filter_type.value == filter_value else ''}{filter_type.label}",
                    callback_data=f"saved:batchfilter:{filter_type.value}",
                )
                for filter_type in filters[index:index + 2]
            ])
        rows.extend([
            [B("Yes ✓" if prompt_large_files else "Yes", callback_data="saved:largeprompt:yes"),
             B("No ✓" if not prompt_large_files else "No", callback_data="saved:largeprompt:no")],
            [B("Continue ➜", callback_data="saved:continue")],
            [B("Cancel setup", callback_data="saved:cancel")],
        ])
        return M(rows)

    @staticmethod
    def _caption_mode(captions: dict[str, bool]) -> str:
        if captions["original"] and captions["custom"]:
            return "append"
        if captions["original"]:
            return "keep"
        if captions["custom"]:
            return "replace"
        return "remove"

    async def _ask_transfer_options(self, chat_id, state, destination: Destination) -> None:
        settings = await self.repos.settings.get(state.data["user_id"])
        original, custom = quick_caption_flags(settings)
        options = {
            "captions": {"original": original, "custom": custom},
            "thumbnail_mode": resolve_thumbnail_mode(
                settings.get("quick_thumbnail_mode"),
                preserve_thumbnail=bool(settings.get("quick_preserve_thumbnail", True)),
                generate_thumbnail=bool(settings.get("quick_generate_thumbnail", True)),
            ),
        }
        card = await self._show(
            chat_id,
            state.card_message_id,
            f"⚙️ <b>Batch settings → {html_escape(destination.label)}</b>\n\n"
            "Choose caption and thumbnail settings for this batch. "
            "These choices apply only to this transfer.",
            self._options_keyboard(options), new_message=True,
        )
        if card:
            state.card_message_id = card
            state.data["destination"] = destination.to_dict()
            state.data["transfer_options"] = options
            state.awaiting = "batch_transfer_options"

    async def _ask_batch_filter(self, chat_id, state) -> None:
        filter_value = state.data.setdefault("batch_filter", FilterType.EVERYTHING.value)
        prompt_large_files = bool(state.data.setdefault("prompt_large_files", False))
        card = await self._show(
            chat_id,
            state.card_message_id,
            "▦ <b>Batch filter and large-file prompt</b>\n\n"
            f"Content filter: <b>{html_escape(FilterType(filter_value).label)}</b>\n"
            f"Warn before files over 200 MB: <b>{'Yes' if prompt_large_files else 'No'}</b>\n\n"
            "When enabled, each large file waits up to 60 seconds for your Skip choice. "
            "No response means continue automatically.",
            self._batch_filter_keyboard(filter_value, prompt_large_files), new_message=True,
        )
        if card:
            state.card_message_id = card
            state.awaiting = "batch_filter_options"

    async def handle_batch_input(self, user_id: int, chat_id: int, message: Any) -> bool:
        state = self.conversations.get(user_id)
        if not state or state.name != "saved_batch" or not state.awaiting:
            return False
        if state.data["chat_id"] != chat_id:
            return False
        if state.awaiting in {"batch_transfer_options", "batch_filter_options"}:
            return True
        if state.awaiting == "batch_destination_choice":
            # Keep the choice and its buttons visible until the user selects one.
            return True
        try:
            gateway = await self.accounts.get_gateway(user_id, state.data["account_id"])
            if state.awaiting == "batch_destination_id":
                value = (getattr(message, "text", None) or "").strip()
                if not re.fullmatch(r"-?[0-9]{1,20}", value) or int(value) == 0:
                    raise ValueError("Send a numeric destination ID, for example -1001234567890.")
                try:
                    destination = await asyncio.wait_for(gateway.resolve_chat(int(value)), timeout=30)
                except PermanentError as exc:
                    raise ValueError("Your linked account cannot access this destination. Check the numeric ID and account access.") from exc
                await asyncio.wait_for(gateway.ensure_destination_sendable(destination.chat_id), timeout=30)
                await self._ask_transfer_options(
                    chat_id, state, Destination(destination.chat_id, destination.title)
                )
                return True
            reference = source_message_from_input(message)
            source = await asyncio.wait_for(self._source(gateway, reference), timeout=30)
            destination = Destination.from_dict(state.data["destination"])
            if source.chat_id == destination.chat_id:
                raise ValueError("Source and destination cannot be the same chat. Use /cancel to change the destination.")
            if state.awaiting == "batch_start":
                card = await self._show(chat_id, state.card_message_id,
                    f"↔ <b>Batch → {html_escape(destination.label)}</b>\n\nSource: {html_escape(source.title)}\nStart: {reference.message_id}\n\n"
                    "Send the <b>end message link</b> or forward the end message from this same source.",
                    self._cancel_keyboard(), new_message=True)
                if card:
                    state.card_message_id = card
                    state.data.update(source=source.to_dict(), start_id=reference.message_id)
                    state.awaiting = "batch_end"
                return True
            if source.chat_id != state.data["source"]["chat_id"]:
                raise ValueError("The end message must be from the same source as the start message.")
            if reference.message_id < state.data["start_id"]:
                raise ValueError("The end message must be at or after the start message.")
            card = await self._show(chat_id, state.card_message_id,
                f"↔ <b>Batch → {html_escape(destination.label)}</b>\n\nTrying to download…", new_message=True)
            if not card:
                return True
            state.card_message_id = card
            await self._launch(user_id, chat_id, state.data["account_id"], gateway, source,
                state.data["start_id"], reference.message_id, "batch", state.card_message_id,
                destination, transfer_options=state.data["transfer_options"],
                caption_options=state.data["caption_options"],
                filter_type=FilterType(state.data.get("batch_filter", FilterType.EVERYTHING.value)),
                prompt_large_files=bool(state.data.get("prompt_large_files", False)))
            self.conversations.clear(user_id)
        except Exception as exc:
            prompt = "numeric destination ID" if state.awaiting == "batch_destination_id" else (
                "start message" if state.awaiting == "batch_start" else "end message")
            card = await self._show(chat_id, state.card_message_id,
                f"✕ <b>Cannot transfer</b>\n{html_escape(self._error(exc))}\n\nSend the {prompt} again, or use /cancel.",
                M([[B("Cancel setup", callback_data="saved:cancel")]]))
            if card:
                state.card_message_id = card
        return True

    async def download_link(self, user_id: int, chat_id: int, args: list[str]) -> None:
        if len(args) != 1:
            await self.sender.send_message(chat_id, "Usage: /dw https://t.me/channel/123")
            return
        try:
            reference = parse_message_link(args[0])
            account_id = await self._account(user_id)
            settings = await self.repos.settings.get(user_id)
            original, custom = quick_caption_flags(settings)
            options = {
                "captions": {"original": original, "custom": custom},
                "thumbnail_mode": resolve_thumbnail_mode(
                    settings.get("quick_thumbnail_mode"),
                    preserve_thumbnail=bool(settings.get("quick_preserve_thumbnail", True)),
                    generate_thumbnail=bool(settings.get("quick_generate_thumbnail", True)),
                ),
            }
            card = await self._show(
                chat_id,
                None,
                "⚙️ <b>Download → Saved Messages</b>\n\n"
                "Choose caption and thumbnail settings for this download. "
                "These choices apply only to this transfer.",
                self._options_keyboard(options),
            )
            if card:
                self.conversations.set(user_id, ConversationState(
                    "saved_dw",
                    data={
                        "chat_id": chat_id,
                        "user_id": user_id,
                        "account_id": account_id,
                        "reference": {"reference": reference.reference, "message_id": reference.message_id},
                        "transfer_options": options,
                    },
                    awaiting="dw_transfer_options",
                    card_message_id=card,
                ))
        except Exception as exc:
            await self.sender.send_message(chat_id, f"✕ <b>Cannot transfer</b>\n{html_escape(self._error(exc))}")

    async def skip_large_link(self, user_id: int, chat_id: int, args: list[str]) -> None:
        if len(args) != 1:
            await self.sender.send_message(
                chat_id, "Usage: /skip https://t.me/channel/123"
            )
            return
        try:
            reference = parse_message_link(args[0])
            account_id = await self._account(user_id)
            gateway = await self.accounts.get_gateway(user_id, account_id)
            source = await asyncio.wait_for(
                gateway.resolve_chat(reference.reference), timeout=30
            )
            skipped = await self.engine.skip_large_file_by_source(
                source.chat_id, reference.message_id, user_id, chat_id
            )
        except Exception as exc:
            await self.sender.send_message(chat_id, f"✕ {html_escape(self._error(exc))}")
            return
        await self.sender.send_message(
            chat_id,
            "⏭ That large file was skipped before download."
            if skipped else "That file has already started, or its 60-second skip window expired."
        )

    async def _launch(self, user_id, chat_id, account_id, gateway, source, start, end, workflow, card,
                      destination: Destination | None = None, *,
                      transfer_options: dict[str, Any], caption_options: CaptionOptions,
                      filter_type: FilterType = FilterType.EVERYTHING,
                      prompt_large_files: bool = False):
        options = transfer_options
        if destination is None:
            saved = await gateway.resolve_chat("me")
            if saved.chat_id <= 0:
                raise ValueError("Could not resolve this linked account's Saved Messages.")
            destination = Destination(saved.chat_id, "Saved Messages")
        await asyncio.wait_for(gateway.ensure_destination_sendable(destination.chat_id), timeout=30)
        config = TransferConfig(
            account_id=account_id, source=source,
            destinations=[destination],
            mode=TransferMode.DOWNLOAD_UPLOAD, start_id=start, end_id=end,
            filter=filter_type,
            prompt_large_files=prompt_large_files if workflow == "batch" else False,
            options=TransferOptions(
                caption=caption_options,
                dedupe=False,
                thumbnail_mode=options["thumbnail_mode"],
            ),
            delay_seconds=0.0,
        )
        config.validate()
        await self.engine.start(config, user_id, report_chat_id=chat_id,
            workflow=workflow, progress_message_id=card)

    async def callback(self, user_id: int, chat_id: int, callback, parts: list[str]) -> None:
        if len(parts) == 4 and parts[1] == "skiplarge":
            try:
                message_id = int(parts[3])
            except ValueError:
                return
            if await self.engine.skip_large_file_message(parts[2], message_id, user_id, chat_id):
                if callback.message:
                    await self.sender.edit_message_text(
                        chat_id,
                        callback.message.id,
                        f"⏭ <b>Message {message_id} skipped</b>; it will not be downloaded.",
                        reply_markup=None,
                    )
            else:
                await self.sender.answer_callback(
                    callback.id, "This large-file decision has already expired.", alert=True
                )
            return
        if len(parts) == 4 and parts[1] == "continuelarge":
            try:
                message_id = int(parts[3])
            except ValueError:
                return
            if await self.engine.continue_large_file_message(parts[2], message_id, user_id, chat_id):
                if callback.message:
                    await self.sender.edit_message_text(
                        chat_id,
                        callback.message.id,
                        f"▶ <b>Continuing message {message_id}</b>; download is starting now.",
                        reply_markup=None,
                    )
            else:
                await self.sender.answer_callback(
                    callback.id, "This large-file decision has already expired.", alert=True
                )
            return
        if len(parts) == 3 and parts[1] in {"prev", "next"}:
            runtime = self.engine.get_runtime(parts[2])
            if (runtime and runtime.user_id == user_id and runtime.run.workflow in {"batch", "dw"}
                    and (runtime.run.report_chat_id or runtime.user_id) == chat_id
                    and callback.message and callback.message.id == runtime.run.progress_message_id):
                await self.engine.select_parallel_download(
                    runtime.run.run_id, -1 if parts[1] == "prev" else 1
                )
            return
        if len(parts) == 3 and parts[1] == "refresh":
            runtime = self.engine.get_runtime(parts[2])
            if (runtime and runtime.user_id == user_id and runtime.run.workflow in {"batch", "dw"}
                    and (runtime.run.report_chat_id or runtime.user_id) == chat_id
                    and callback.message and callback.message.id == runtime.run.progress_message_id):
                await self.engine.progress.refresh(self.engine.snapshot(runtime))
            return
        if len(parts) == 3 and parts[1] in {"skip", "stop"}:
            runtime = self.engine.get_runtime(parts[2])
            if (runtime and runtime.user_id == user_id and runtime.run.workflow in {"batch", "dw"}
                    and (runtime.run.report_chat_id or runtime.user_id) == chat_id
                    and callback.message and callback.message.id == runtime.run.progress_message_id):
                if parts[1] == "skip":
                    await self.engine.skip_current(runtime.run.run_id)
                else:
                    await self.engine.stop(runtime.run.run_id)
            return
        state = self.conversations.get(user_id)
        if (
            len(parts) == 3
            and state
            and state.name == "saved_batch"
            and state.awaiting == "batch_filter_options"
            and state.data["chat_id"] == chat_id
            and callback.message
            and state.card_message_id == callback.message.id
        ):
            if parts[1] == "batchfilter" and parts[2] in {item.value for item in FilterType}:
                state.data["batch_filter"] = parts[2]
            elif parts[1] == "largeprompt" and parts[2] in {"yes", "no"}:
                state.data["prompt_large_files"] = parts[2] == "yes"
            else:
                return
            card = await self._show(
                chat_id, state.card_message_id,
                "▦ <b>Batch filter and large-file prompt</b>\n\n"
                f"Content filter: <b>{html_escape(FilterType(state.data['batch_filter']).label)}</b>\n"
                f"Warn before files over 200 MB: <b>{'Yes' if state.data['prompt_large_files'] else 'No'}</b>\n\n"
                "When enabled, each large file waits up to 60 seconds for your Skip choice. "
                "No response means continue automatically.",
                self._batch_filter_keyboard(
                    state.data["batch_filter"], state.data["prompt_large_files"]
                ),
            )
            if card:
                state.card_message_id = card
            return
        if (
            len(parts) == 4
            and parts[1] == "option"
            and state
            and state.name in {"saved_batch", "saved_dw"}
            and state.awaiting in {"batch_transfer_options", "dw_transfer_options"}
            and state.data["chat_id"] == chat_id
            and callback.message
            and state.card_message_id == callback.message.id
        ):
            options = {
                "captions": dict(state.data["transfer_options"]["captions"]),
                "thumbnail_mode": state.data["transfer_options"]["thumbnail_mode"],
            }
            if parts[2] == "caption" and parts[3] in {"original", "custom"}:
                option = parts[3]
                options["captions"][option] = not options["captions"][option]
            elif parts[2] == "thumbnail" and parts[3] in {"preserve", "first_frame", "best_frame"}:
                options["thumbnail_mode"] = parts[3]
            else:
                return
            card = await self._show(
                chat_id,
                state.card_message_id,
                "⚙️ <b>Choose transfer settings</b>\n\n"
                "These choices apply only to this transfer.",
                self._options_keyboard(options),
            )
            if card:
                state.card_message_id = card
                state.data["transfer_options"] = options
            return
        if len(parts) == 2 and parts[1] == "continue":
            if (
                state and state.name == "saved_batch"
                and state.awaiting == "batch_filter_options"
                and state.data["chat_id"] == chat_id
                and callback.message
                and state.card_message_id == callback.message.id
            ):
                destination = Destination.from_dict(state.data["destination"])
                await self._ask_start(chat_id, state, destination)
                return
            if not (
                state and state.name in {"saved_batch", "saved_dw"}
                and state.awaiting in {"batch_transfer_options", "dw_transfer_options"}
                and state.data["chat_id"] == chat_id
                and callback.message
                and state.card_message_id == callback.message.id
            ):
                return
            try:
                await self._continue_transfer_options(user_id, chat_id, state)
            except Exception as exc:
                card = await self._show(
                    chat_id,
                    state.card_message_id,
                    f"✕ <b>Cannot continue</b>\n{html_escape(self._error(exc))}\n\n"
                    "Update the choices or try again.",
                    self._options_keyboard(state.data["transfer_options"]),
                )
                if card:
                    state.card_message_id = card
            return
        if len(parts) == 3 and parts[1] == "destination" and parts[2] in {"yes", "no"}:
            if not (state and state.name == "saved_batch" and state.awaiting == "batch_destination_choice"
                    and state.data["chat_id"] == chat_id and callback.message
                    and state.card_message_id == callback.message.id):
                return
            try:
                if parts[2] == "yes":
                    card = await self._show(chat_id, state.card_message_id,
                        "↗ <b>Batch destination</b>\n\nSend the <b>numeric destination ID</b>, for example "
                        "<code>-1001234567890</code>.\nYour linked account must be able to upload there.",
                        self._cancel_keyboard(), new_message=True)
                    if card:
                        state.card_message_id = card
                        state.awaiting = "batch_destination_id"
                else:
                    gateway = await self.accounts.get_gateway(user_id, state.data["account_id"])
                    saved = await asyncio.wait_for(gateway.resolve_chat("me"), timeout=30)
                    if saved.chat_id <= 0:
                        raise ValueError("Could not resolve this linked account's Saved Messages.")
                    await self._ask_transfer_options(
                        chat_id, state, Destination(saved.chat_id, "Saved Messages")
                    )
            except Exception as exc:
                card = await self._show(chat_id, state.card_message_id,
                    f"✕ <b>Cannot choose destination</b>\n{html_escape(self._error(exc))}\n\nChoose Yes or No again, or /cancel.",
                    self._destination_keyboard())
                if card:
                    state.card_message_id = card
            return
        if len(parts) > 1 and parts[1] == "cancel":
            if (state and state.name in {"saved_batch", "saved_dw"} and state.data["chat_id"] == chat_id
                    and callback.message and state.card_message_id == callback.message.id):
                await self._show(chat_id, state.card_message_id, "Transfer setup cancelled.")
                self.conversations.clear(user_id)
            return
    async def _continue_transfer_options(self, user_id: int, chat_id: int, state) -> None:
        settings = await self.repos.settings.get(user_id)
        caption_options = quick_caption_options({
            **settings,
            "quick_caption_mode": self._caption_mode(
                state.data["transfer_options"]["captions"]
            ),
        })
        state.data["caption_options"] = caption_options
        if state.name == "saved_batch":
            await self._ask_batch_filter(chat_id, state)
            return

        reference_data = state.data["reference"]
        reference = SourceMessage(reference_data["reference"], reference_data["message_id"])
        gateway = await self.accounts.get_gateway(user_id, state.data["account_id"])
        source = await asyncio.wait_for(
            self._source(gateway, reference, require_content=True), timeout=30
        )
        card = await self._show(
            chat_id, state.card_message_id,
            "↓ <b>Download → Saved Messages</b>\n\nTrying to download…",
        )
        if not card:
            return
        state.card_message_id = card
        await self._launch(
            user_id, chat_id, state.data["account_id"], gateway, source,
            reference.message_id, reference.message_id, "dw", card,
            transfer_options=state.data["transfer_options"],
            caption_options=state.data["caption_options"],
        )
        self.conversations.clear(user_id)
