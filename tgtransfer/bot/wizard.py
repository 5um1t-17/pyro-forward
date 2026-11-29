from __future__ import annotations

import copy
import logging
from collections import Counter
from datetime import datetime, timezone
from typing import Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from tgtransfer.bot.icons import button as B
from pyrogram.types import InlineKeyboardMarkup as M

from tgtransfer.bot import format as fmt
from tgtransfer.bot.access import AccessControl
from tgtransfer.bot.keyboards import ensure_close
from tgtransfer.bot.keyboards import (
    back_close,
    contact_keyboard,
)
from tgtransfer.bot.sender import SafeBotSender
from tgtransfer.bot.state import ConversationManager, ConversationState
from tgtransfer.config import Settings
from tgtransfer.db.repositories import Repositories
from tgtransfer.scheduler.service import SchedulerService
from tgtransfer.telegram.manager import AccountError, AccountManager
from tgtransfer.transfer.captions import sanitize_custom_caption
from tgtransfer.transfer.engine import TransferEngine
from tgtransfer.transfer.models import (
    ChatInfo,
    Destination,
    FilterType,
    ScheduleSpec,
    TransferConfig,
    TransferMode,
    TransferOptions,
)
from tgtransfer.utils import html_escape, parse_chat_ref, parse_int, utcnow

log = logging.getLogger("tgtransfer.bot.wizard")

STEP_ORDER = ["account", "source", "dest", "range", "setup", "review", "schedule"]
CHECK = "✓"
UNCHECK = "☐"
WEEKDAYS = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]


def _callback(prefix: str, value: Any) -> str:
    return f"{prefix}:{value}"


def _unique_chat_dicts(items: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Keep one browser entry per Telegram chat ID without merging same-name chats."""
    result: list[dict[str, Any]] = []
    seen: set[int] = set()
    for item in items:
        try:
            chat_id = int(item["chat_id"])
        except (KeyError, TypeError, ValueError):
            continue
        if chat_id in seen:
            continue
        seen.add(chat_id)
        result.append(item)
    return result


def _chat_display_labels(items: list[dict[str, Any]]) -> list[str]:
    titles = [str(item.get("title") or item.get("chat_id")) for item in items]
    counts = Counter(title.casefold() for title in titles)
    labels: list[str] = []
    for title, item in zip(titles, items):
        if counts[title.casefold()] > 1:
            suffix = f"@{item['username']}" if item.get("username") else f"ID {item.get('chat_id')}"
            title = f"{title} · {suffix}"
        if item.get("is_owner"):
            title = f"{title} · Owner"
        elif item.get("is_admin"):
            title = f"{title} · Admin"
        labels.append(title)
    return labels


class Wizard:
    def __init__(
        self,
        settings: Settings,
        repos: Repositories,
        access: AccessControl,
        accounts: AccountManager,
        engine: TransferEngine,
        scheduler: SchedulerService,
        sender: SafeBotSender,
        conversations: ConversationManager,
    ):
        self.settings = settings
        self.repos = repos
        self.access = access
        self.accounts = accounts
        self.engine = engine
        self.scheduler = scheduler
        self.sender = sender
        self.conversations = conversations

    async def start_new(
        self,
        user_id: int,
        chat_id: int,
        *,
        job_id: str | None = None,
        config: TransferConfig | None = None,
        message_id: int | None = None,
    ) -> None:
        previous = self.conversations.get(user_id)
        state = ConversationState(name="wizard", data={})
        state.card_message_id = message_id or (
            previous.card_message_id if previous else None
        )
        data = state.data
        data["job_id"] = job_id
        data["destinations"] = {}
        data["source"] = None
        data["account_id"] = config.account_id if config else None
        if config:
            config.force_download_upload()
        data["mode"] = TransferMode.DOWNLOAD_UPLOAD.value
        data["selected_message_ids"] = list(config.selected_message_ids) if config and config.selected_message_ids is not None else None
        data["filter"] = config.filter.value if config else FilterType.EVERYTHING.value
        data["count"] = config.count if config else None
        data["start_id"] = config.start_id if config else None
        data["end_id"] = config.end_id if config else None
        preferences = await self.repos.settings.get(user_id)
        saved_delay = preferences.get("default_delay_seconds")
        data["delay"] = config.delay_seconds if config else (
            self.settings.default_delay_seconds if saved_delay is None else float(saved_delay)
        )
        data["options"] = (
            config.options.to_dict() if config
            else TransferOptions(preserve_thumbnail=True, generate_thumbnail=True).to_dict()
        )
        data["schedule"] = config.schedule.to_dict() if config and config.schedule else None
        data["title"] = config.title if config else ""
        data["browse"] = []
        data["browse_page"] = 0
        data["dest_browse"] = []
        data["dest_page"] = 0
        data["dest_browse_mode"] = "all"
        data["dest_browse_cache"] = {}
        data["sched_kind"] = None
        data["sched_time"] = None
        data["sched_day"] = 0
        data["sched_run_at"] = None
        if config:
            data["source"] = config.source.to_dict()
            data["destinations"] = {
                str(d.chat_id): d.to_dict() for d in config.destinations
            }
        self.conversations.set(user_id, state)
        if not data["account_id"]:
            account_id = await self.repos.users.get_active_account(user_id)
            data["account_id"] = account_id
        if not config and data["account_id"] and await self.repos.accounts.get(user_id, data["account_id"]):
            data["step"] = "source_type"
        if data["source"] and data["destinations"] and (
            data["count"] is not None or (data["start_id"] and data["end_id"])
        ):
            await self._render_review(user_id, chat_id, state)
        else:
            await self.show(user_id, chat_id, state)
        if state.render_failed and previous is not None:
            self.conversations.set(user_id, previous)

    async def show(self, user_id: int, chat_id: int, state: ConversationState) -> None:
        data = state.data
        step = data.get("step") or "account"
        if data.get("source") is None and step in {
            "dest",
            "dest_browse",
            "dest_saved",
            "range",
            "setup",
            "filter",
            "options",
            "review",
            "schedule",
            "sched_input",
        }:
            step = "source"
        if not data.get("destinations") and step in {
            "range",
            "setup",
            "filter",
            "options",
            "review",
            "schedule",
            "sched_input",
        }:
            step = "dest"
        data["step"] = step
        handlers = {
            "account": self._render_account,
            "source_type": self._render_source_type,
            "source_confirm": self._render_source_confirm,
            "dest_confirm": self._render_dest_confirm,
            "source": self._render_source,
            "source_browse": self._render_source_browse,
            "source_saved": self._render_source_saved,
            "dest": self._render_dest,
            "dest_browse": self._render_dest_browse,
            "dest_saved": self._render_dest_saved,
            "range": self._render_range,
            "setup": self._render_setup,
            "mode": self._render_setup,
            "filter": self._render_setup,
            "options": self._render_setup,
            "review": self._render_review,
            "schedule": self._render_schedule,
        }
        renderer = handlers.get(step, self._render_account)
        await renderer(user_id, chat_id, state)

    async def _render(
        self,
        state: ConversationState,
        text: str,
        keyboard: M | None,
        *,
        allow_during_flood: bool = False,
    ) -> bool:
        keyboard = ensure_close(keyboard, "wiz:close")
        card_id = state.card_message_id
        step = str(state.data.get("step") or "")
        state.render_failed = False
        message = await self.sender.send_message(
            state.data["chat_id"],
            text,
            reply_markup=keyboard,
            allow_during_flood=allow_during_flood,
        )
        if message:
            state.card_message_id = message.id
            state.data["_rendered_step"] = step
            state.rendered_data = state.clone_data()
            state.rendered_awaiting = state.awaiting
            if card_id and card_id != message.id:
                await self.sender.delete_message(state.data["chat_id"], card_id)
            return True
        state.render_failed = True
        if state.rendered_data is not None:
            state.data = copy.deepcopy(state.rendered_data)
            state.awaiting = state.rendered_awaiting
        return False

    def _state_chat(self, user_id: int, chat_id: int, state: ConversationState) -> None:
        state.data["chat_id"] = chat_id
        if not state.data.get("account_id"):
            state.data["account_id"] = None

    async def _render_account(
        self, user_id: int, chat_id: int, state: ConversationState
    ) -> None:
        state.data["chat_id"] = chat_id
        state.awaiting = None
        data = state.data
        accounts = await self.repos.accounts.list(user_id)
        active_id = data.get("account_id") or await self.repos.users.get_active_account(user_id)
        data["account_id"] = active_id
        header = (
            "→ <b>New transfer</b>\n\nChoose the linked Telegram account that will read and send.\n\n"
        )
        if not accounts:
            text = (
                "→ <b>New transfer</b>\n\n"
                "You need a linked Telegram account before transfers can run.\n\n"
                "Add one from Accounts; a phone number, login code, and optional two-step password are required."
            )
            keyboard = M(
                [
                    [B("Add account", callback_data="acct:add")],
                    [B("Accounts", callback_data="menu:accounts"), B("Close", callback_data="wiz:close")],
                ]
            )
            await self._render(state, text, keyboard)
            return
        text = header + fmt.accounts_text(accounts, active_id)
        rows = [
            [
                B(
                    f"{CHECK if account['account_id'] == active_id else UNCHECK} "
                    f"{account.get('label') or account['account_id']}",
                    callback_data=_callback("wiz:acct", account["account_id"]),
                )
            ]
            for account in accounts[:10]
        ]
        rows.append([B("Continue", callback_data="wiz:next")])
        rows.append(
            [
                B("Accounts", callback_data="menu:accounts"),
                B("Close", callback_data="wiz:close"),
            ]
        )
        await self._render(state, text, M(rows))

    async def _render_source_type(self, user_id, chat_id, state):
        state.data.update(chat_id=chat_id, step="source_type")
        state.awaiting = None
        choices = [("pg", "Private group"), ("pubg", "Public group"),
                   ("pc", "Private channel"), ("pubc", "Public channel")]
        buttons = [B(label, callback_data=f"wiz:source_type:{key}") for key, label in choices]
        await self._render(state,
            "↓ <b>New transfer</b>\n\nWhat kind of source chat is it?\n"
            "This is used for validation; auto-detect works too.",
            M([buttons[:2], buttons[2:],
               [B("Auto-detect", callback_data="wiz:source_type:any")],
               [B("Accounts", callback_data="menu:accounts"), B("Main menu", callback_data="menu:main")]]))

    async def _render_source_confirm(self, user_id, chat_id, state):
        state.data.update(chat_id=chat_id, step="source_confirm")
        state.awaiting = None
        source = state.data["source"]
        await self._render(state,
            f"✓ <b>Source set</b>\n\nName: <b>{html_escape(source['title'])}</b>\n"
            f"ID: <code>{source['chat_id']}</code>\nType: <code>{html_escape(source.get('chat_type', 'chat'))}</code>\n\n"
            "Confirm the source to choose a destination.",
            M([[B("Confirm source", callback_data="wiz:source_ok"), B("Change", callback_data="wiz:src_manual")],
               [B("Back", callback_data="wiz:back")]]))

    async def _render_dest_confirm(self, user_id, chat_id, state):
        state.data.update(chat_id=chat_id, step="dest_confirm")
        state.awaiting = None
        destinations = state.data.get("destinations") or {}
        details = "\n\n".join(f"Name: <b>{html_escape(d['title'])}</b>\nID: <code>{d['chat_id']}</code>"
                                for d in destinations.values())
        await self._render(state, "✓ <b>Destination set</b>\n\n" + details,
            M([[B("Confirm destination", callback_data="wiz:dest_ok"), B("Change", callback_data="wiz:dest_change")],
               [B("Back", callback_data="wiz:back")]]))

    def _validate_source_type(self, state, chat):
        selected = state.data.get("source_type", "any")
        if selected == "any":
            return
        group = chat.chat_type in {"group", "supergroup"}
        expected_group = selected in {"pg", "pubg"}
        public = bool(chat.username)
        if group != expected_group or public != (selected in {"pubg", "pubc"}):
            raise ValueError("That chat does not match the selected source type. Go back and choose Auto-detect or the correct type.")

    async def _render_source(
        self, user_id: int, chat_id: int, state: ConversationState
    ) -> None:
        data = state.data
        data["chat_id"] = chat_id
        state.awaiting = "source_manual"
        data["step"] = "source"
        source = data.get("source")
        text = (
            "↓ <b>Step 1 — Source</b>\n\nWhere should messages come from?\n\n"
            "Send a public or private link, @username, numeric chat ID, or forward a message "
            "from the source. You can also browse channels and groups where you are an owner "
            "or administrator."
        )
        if source:
            text += f"\n\n<b>Selected:</b> {html_escape(source.get('title', ''))}"
        rows = [
            [B("Enter link or ID", callback_data="wiz:src_manual"), B("Forward a message", callback_data="wiz:src_forward")],
            [B("Browse my chats", callback_data="wiz:src_browse")],
        ]
        if await self._has_saved_sources(user_id):
            rows.append([B("Recently used sources", callback_data="wiz:src_saved")])
        rows.append([B("Back", callback_data="wiz:back"), B("Close", callback_data="wiz:close")])
        await self._render(state, text, M(rows))

    async def _has_saved_sources(self, user_id: int) -> bool:
        return bool(await self._saved_sources(user_id))

    async def _saved_sources(self, user_id: int) -> list[ChatInfo]:
        found: dict[int, ChatInfo] = {}
        for job in await self.repos.jobs.list(user_id, limit=50):
            try:
                config = TransferConfig.from_dict(job["config"])
            except Exception:
                continue
            found[config.source.chat_id] = config.source
        return list(found.values())

    async def _render_source_saved(
        self, user_id: int, chat_id: int, state: ConversationState
    ) -> None:
        data = state.data
        data["chat_id"] = chat_id
        data["step"] = "source_saved"
        sources = await self._saved_sources(user_id)
        data["browse"] = [source.to_dict() for source in sources[:20]]
        data["browse_page"] = 0
        await self._render_source_list(state, title="Recently used sources")

    async def _render_source_list(self, state: ConversationState, title: str) -> None:
        data = state.data
        items = data.get("browse") or []
        page = data.get("browse_page", 0)
        page_size = 8
        pages = max(1, (len(items) + page_size - 1) // page_size)
        page = max(0, min(page, pages - 1))
        data["browse_page"] = page
        text = (
            f"<b>{html_escape(title)}</b> ({page + 1}/{pages})\n\n"
            "Select a group or channel where the linked account is an owner or administrator."
        )
        rows: list[list[Any]] = []
        labels = _chat_display_labels(items)
        for index, item in enumerate(items[page * page_size : (page + 1) * page_size], start=page * page_size):
            label = labels[index]
            rows.append(
                [B(label[:60], callback_data=_callback("wiz:src_pick", index))]
            )
        if not items:
            rows.append([B("No chats found", callback_data="wiz:noop")])
        if pages > 1:
            rows.append(
                [
                    B("Prev", callback_data=_callback("wiz:src_page", max(0, page - 1))),
                    B(f"{page + 1}/{pages}", callback_data="wiz:noop"),
                    B("Next", callback_data=_callback("wiz:src_page", min(pages - 1, page + 1))),
                ]
            )
        rows.append([B("Back", callback_data="wiz:back"), B("Close", callback_data="wiz:close")])
        await self._render(state, text, M(rows))

    async def _render_source_browse(
        self, user_id: int, chat_id: int, state: ConversationState
    ) -> None:
        data = state.data
        data["chat_id"] = chat_id
        data["step"] = "source_browse"
        state.awaiting = None
        if not data.get("browse") or data.get("browse_loaded") is not True:
            await self._render(state, "<b>Loading chats…</b>", None)
            try:
                gateway = await self._gateway(user_id, state)
                chats = await gateway.list_admin_chats(limit=None)
            except Exception as exc:
                await self._render(
                    state,
                    f"<b>Could not list chats</b>\n\n{html_escape(str(exc))}",
                    M([[B("Try again", callback_data="wiz:src_browse")], [B("Back", callback_data="wiz:back")]]),
                )
                return
            data["browse"] = _unique_chat_dicts([chat.to_dict() for chat in chats])
            data["browse_loaded"] = True
            data["browse_page"] = 0
        await self._render_source_list(state, title="Your channels and groups")

    async def _render_dest(
        self, user_id: int, chat_id: int, state: ConversationState
    ) -> None:
        data = state.data
        data["chat_id"] = chat_id
        data["step"] = "dest"
        state.awaiting = None
        selected = data.get("destinations") or {}
        source = data.get("source") or {}
        text = (
            "↓ <b>Step 2 — Destination</b>\n\nWhere should the messages be transferred to?\nSelect one or more chats below.\n\n"
            "Albums stay together. Each destination receives the same items."
        )
        if source:
            text += f"\n\n<b>Source:</b> {html_escape(source.get('title', ''))}"
        if selected:
            labels = ", ".join(item.get("title", str(key)) for key, item in selected.items())
            text += f"\n<b>Selected:</b> {html_escape(labels)}"
        rows = [
            [B("Browse chats", callback_data="wiz:dest_browse"), B("My groups/channels", callback_data="wiz:dest_mine")],
            [B("Saved Messages", callback_data="wiz:dest_self"), B("Enter chat manually", callback_data="wiz:dest_manual")],
        ]
        if await self._saved_destinations(user_id):
            rows.append([B("Saved destinations", callback_data="wiz:dest_saved")])
        if selected:
            rows.append([B("Continue", callback_data="wiz:next")])
        rows.append([B("Back", callback_data="wiz:back"), B("Close", callback_data="wiz:close")])
        await self._render(state, text, M(rows))

    async def _saved_destinations(self, user_id: int) -> list[Destination]:
        found: dict[int, Destination] = {}
        for job in await self.repos.jobs.list(user_id, limit=50):
            try:
                config = TransferConfig.from_dict(job["config"])
            except Exception:
                continue
            for destination in config.destinations:
                found[destination.chat_id] = destination
        return list(found.values())

    async def _render_dest_saved(
        self, user_id: int, chat_id: int, state: ConversationState
    ) -> None:
        data = state.data
        data["chat_id"] = chat_id
        data["step"] = "dest_saved"
        destinations = await self._saved_destinations(user_id)
        data["dest_browse"] = [destination.to_dict() for destination in destinations[:30]]
        data["dest_browse_mode"] = "saved"
        data["dest_page"] = 0
        await self._render_dest_list(state, title="Saved destinations")

    async def _render_dest_browse(
        self, user_id: int, chat_id: int, state: ConversationState
    ) -> None:
        data = state.data
        data["chat_id"] = chat_id
        data["step"] = "dest_browse"
        state.awaiting = None
        mode = data.get("dest_browse_mode") or "all"
        if mode not in {"all", "mine"}:
            mode = "all"
            data["dest_browse_mode"] = mode
        cache = data.setdefault("dest_browse_cache", {})
        # Keep the current "my groups/channels" view fresh whenever the user
        # opens it; the gateway's short cache and cached role checks make this
        # inexpensive while picking up recently joined or promoted chats.
        if mode not in cache or mode == "mine":
            title = "your groups and channels" if mode == "mine" else "sendable chats"
            await self._render(state, f"<b>Loading {title}…</b>", None)
            try:
                gateway = await self._gateway(user_id, state)
                chats = (
                    await gateway.list_admin_chats(limit=None)
                    if mode == "mine"
                    else await gateway.list_sendable_chats(limit=100)
                )
            except Exception as exc:
                await self._render(
                    state,
                    f"<b>Could not list chats</b>\n\n{html_escape(str(exc))}",
                    M([[B("Try again", callback_data=f"wiz:{'dest_mine' if mode == 'mine' else 'dest_browse'}")], [B("Back", callback_data="wiz:back")]]),
                )
                return
            cache[mode] = _unique_chat_dicts([chat.to_dict() for chat in chats])
            data["dest_page"] = 0
        data["dest_browse"] = cache[mode]
        title = "Your groups and channels" if mode == "mine" else "Chats you can send to"
        await self._render_dest_list(state, title=title)

    async def _render_dest_list(self, state: ConversationState, title: str) -> None:
        data = state.data
        items = data.get("dest_browse") or []
        selected = data.get("destinations") or {}
        page = data.get("dest_page", 0)
        page_size = 8
        pages = max(1, (len(items) + page_size - 1) // page_size)
        page = max(0, min(page, pages - 1))
        data["dest_page"] = page
        text = (
            f"<b>{html_escape(title)}</b> ({page + 1}/{pages})\n\n"
            "Tap a chat to add or remove it, then continue."
        )
        if data.get("dest_browse_mode") == "mine":
            text += "\n\nShowing groups and channels where the linked account is an owner or administrator."
        rows: list[list[Any]] = []
        labels = _chat_display_labels(items)
        if data.get("dest_browse_mode") != "saved":
            rows.append(
                [
                    B("All chats", callback_data="wiz:dest_browse"),
                    B("My groups/channels", callback_data="wiz:dest_mine"),
                ]
            )
        for item_index, item in enumerate(items[page * page_size : (page + 1) * page_size], start=page * page_size):
            chat_id = int(item["chat_id"])
            mark = CHECK if str(chat_id) in selected else UNCHECK
            label = labels[item_index]
            rows.append(
                [
                    B(
                        f"{mark} {label[:56]}",
                        callback_data=_callback("wiz:dest_toggle", chat_id),
                    )
                ]
            )
        if not items:
            rows.append([B("No chats found", callback_data="wiz:noop")])
        if pages > 1:
            rows.append(
                [
                    B("Prev", callback_data=_callback("wiz:dest_page", max(0, page - 1))),
                    B(f"{page + 1}/{pages}", callback_data="wiz:noop"),
                    B("Next", callback_data=_callback("wiz:dest_page", min(pages - 1, page + 1))),
                ]
            )
        if selected:
            rows.append([B("Continue", callback_data="wiz:next")])
        rows.append([B("Back", callback_data="wiz:back"), B("Close", callback_data="wiz:close")])
        await self._render(state, text, M(rows))

    async def _render_range(
        self, user_id: int, chat_id: int, state: ConversationState
    ) -> None:
        data = state.data
        data["chat_id"] = chat_id
        data["step"] = "range"
        has_range = bool(data.get("count") or (data.get("start_id") and data.get("end_id")))
        if has_range:
            state.awaiting = None
            current = (
                f"latest {data['count']} messages"
                if data.get("count")
                else f"messages {data['start_id']}–{data['end_id']}"
            )
            text = (
                "↔ <b>Message range</b>\n\n"
                f"Current range: <b>{current}</b>\n\n"
                "Change the range or continue with this selection."
            )
            rows = [
                [B("Change start and end links", callback_data="wiz:range_custom")],
                [B("Continue", callback_data="wiz:next")],
            ]
        else:
            state.awaiting = "range_start"
            text = (
                "↔ <b>Message range</b>\n\n"
                "Send the start message link from the selected source chat."
            )
            rows = []
        rows[0:0] = [
            [B("Latest 10", callback_data="wiz:range_preset:10"), B("Latest 50", callback_data="wiz:range_preset:50")],
            [B("Latest 100", callback_data="wiz:range_preset:100"), B("Latest 500", callback_data="wiz:range_preset:500")],
            [B("Message link range", callback_data="wiz:range_custom"), B("Custom ID range", callback_data="wiz:range_ids")],
            [B("Latest N messages", callback_data="wiz:range_latest")],
        ]
        rows.append([B("Back", callback_data="wiz:back"), B("Close", callback_data="wiz:close")])
        await self._render(state, text, M(rows))

    async def _render_setup(
        self, user_id: int, chat_id: int, state: ConversationState
    ) -> None:
        """Render the strict message filter and relevant re-upload options."""
        data = state.data
        data["chat_id"] = chat_id
        data["step"] = "setup"
        state.awaiting = None
        data["mode"] = TransferMode.DOWNLOAD_UPLOAD.value
        filter_type = FilterType(data.get("filter", FilterType.EVERYTHING.value))
        options = TransferOptions.from_dict(data.get("options"))
        options.hide_forward_header = False
        settings_doc = await self.repos.settings.get(user_id)
        saved_caption = settings_doc.get("custom_caption")
        data["options"] = options.to_dict()
        filter_label = {
            FilterType.EVERYTHING: "Everything",
            FilterType.MEDIA: "Media",
            FilterType.PHOTOS: "Photos",
            FilterType.VIDEOS: "Videos",
            FilterType.DOCUMENTS: "Documents",
            FilterType.TEXT: "Text",
        }[filter_type]
        option_labels: list[str] = []
        if not options.caption.preserve_source:
            option_labels.append("Remove source captions" if options.caption.custom_caption else "Remove captions")
        if options.caption.custom_caption:
            option_labels.append("Custom caption")
        thumbnail_mode = options.selected_thumbnail_mode
        if thumbnail_mode == "preserve":
            option_labels.append("Preserve source thumbnail; random best-frame fallback")
        elif thumbnail_mode == "first_frame":
            option_labels.append("First-frame thumbnail")
        elif thumbnail_mode == "best_frame":
            option_labels.append("Random best-frame thumbnail")
        if not option_labels:
            option_labels.append("Default options")
        lines = [
            "≡ <b>Transfer setup</b>",
            "",
            "Choose only the options you need, then choose which source messages to include.",
            "",
            f"<b>Options:</b> {html_escape(', '.join(option_labels))}",
            f"<b>Message type:</b> {filter_label}",
        ]
        if options.caption.custom_caption:
            lines.append(
                f"<b>Saved caption:</b> Ready · {'source caption kept above it' if options.caption.preserve_source else 'source caption removed; custom caption only'}"
            )
        rows: list[list[Any]] = []
        filters = [
            (FilterType.EVERYTHING, "Everything"),
            (FilterType.MEDIA, "Media"),
            (FilterType.PHOTOS, "Photos"),
            (FilterType.VIDEOS, "Videos"),
            (FilterType.DOCUMENTS, "Documents"),
            (FilterType.TEXT, "Text"),
        ]
        filter_buttons = [
            B(("✓ " if filter_type is item else "") + label,
              callback_data=_callback("wiz:filter", item.value))
            for item, label in filters
        ]

        def toggle(label: str, key: str, enabled: bool, *, show: bool = True) -> None:
            if show:
                rows.append([
                    B(
                        f"{CHECK if enabled else UNCHECK} {label}",
                        callback_data=_callback("wiz:opt", key),
                    )
                ])

        toggle("Remove captions", "caption_source", not options.caption.preserve_source)
        if saved_caption:
            toggle("Use saved custom caption", "caption_custom", bool(options.caption.custom_caption))
        thumbnail_choices = [
            ("preserve", "Source thumbnail + best fallback"),
            ("first_frame", "First frame"),
            ("best_frame", "Random sharp frame"),
            ("none", "No thumbnail"),
        ]
        thumbnail_buttons = [
            B(
                f"{CHECK if thumbnail_mode == mode else UNCHECK} {label}",
                callback_data=f"wiz:thumb:{mode}",
            )
            for mode, label in thumbnail_choices
        ]
        rows.extend([thumbnail_buttons[i:i + 2] for i in range(0, len(thumbnail_buttons), 2)])
        rows.extend([filter_buttons[index:index + 2] for index in range(0, len(filter_buttons), 2)])
        rows.append(
            [
                B(
                    "Continue to schedule ›",
                    callback_data="wiz:setup_done",
                )
            ]
        )
        rows.append([B("‹ Back", callback_data="wiz:back"), B("Close", callback_data="wiz:close")])
        await self._render(state, "\n".join(lines), M(rows))

    async def _render_review(
        self, user_id: int, chat_id: int, state: ConversationState
    ) -> None:
        data = state.data
        data["chat_id"] = chat_id
        data["step"] = "review"
        state.awaiting = None
        try:
            config = await self._build_config(user_id, state)
        except Exception as exc:
            await self._render(
                state,
                f"<b>Cannot review this transfer</b>\n\n{html_escape(str(exc))}",
                M(
                    [
                        [B("Back", callback_data="wiz:back")],
                        [B("Close", callback_data="wiz:close")],
                    ]
                ),
            )
            return
        mode_label = "Download Mode"
        option_lines: list[str] = []
        if not config.options.caption.preserve_source:
            option_lines.append("• Remove source captions" if config.options.caption.custom_caption else "• Remove captions")
        if config.options.caption.custom_caption:
            action = "custom caption only (source caption removed)" if not config.options.caption.preserve_source else "append custom caption below source caption"
            option_lines.append(f"• Saved caption ({action})")
        thumbnail_mode = config.options.selected_thumbnail_mode
        if thumbnail_mode == "preserve":
            option_lines.append("• Preserve source thumbnails; use a random best frame if missing")
        elif thumbnail_mode == "first_frame":
            option_lines.append("• Use the video's first frame as thumbnail")
        elif thumbnail_mode == "best_frame":
            option_lines.append("• Use the sharpest of five random frames as thumbnail")
        if not option_lines:
            option_lines.append("• Default")
        schedule_label = config.schedule.display() if config.schedule else "Run now"
        lines = [
            "≡ <b>Review transfer</b>",
            "",
            f"<b>From</b>  {html_escape(config.source.title)}",
            f"<b>To</b>    {html_escape(', '.join(d.label for d in config.destinations))}",
            "",
            f"<b>Messages</b>  {html_escape(config.range_label)}",
            f"<b>Mode</b>       {mode_label}",
            f"<b>Filter</b>     {html_escape(config.filter.label)}",
        ]
        lines.append(f"<b>Schedule</b>   {html_escape(schedule_label)}")
        lines += [
            "",
            f"<b>Delay</b>      {config.delay_seconds:g}s between messages",
            "",
            "<b>Options</b>",
            *option_lines,
            "",
            "Start the transfer, save it as a reusable job, or edit these settings.",
        ]
        if data.get("job_id"):
            lines.append("<b>Editing:</b> saved job")
        rows: list[list[Any]] = []
        rows.append([B("Start transfer", callback_data="wiz:run"), B("Save as job", callback_data="wiz:save")])
        rows.append([B("Edit settings", callback_data="wiz:edit_menu")])
        rows.append([B("Cancel", callback_data="wiz:close")])
        await self._render(state, "\n".join(lines), M(rows))

    async def _render_schedule(
        self, user_id: int, chat_id: int, state: ConversationState
    ) -> None:
        data = state.data
        data["chat_id"] = chat_id
        data["step"] = "schedule"
        state.awaiting = None
        settings_doc = await self.repos.settings.get(user_id)
        tz_name = settings_doc.get("timezone") or "UTC"
        kind = data.get("sched_kind")
        text = (
            "◷ <b>Schedule</b>\n\nStart now or choose when this transfer should run."
        )
        if kind == "once" and data.get("sched_run_at"):
            text += f"\n\n<b>Run at:</b> {html_escape(data['sched_run_at'])} ({html_escape(tz_name)})"
        if kind in {"daily", "weekly"} and data.get("sched_time"):
            day = WEEKDAYS[int(data.get("sched_day") or 0)] if kind == "weekly" else ""
            text += f"\n\n<b>Repeats:</b> {kind} {day} at {html_escape(data['sched_time'])}"
        rows: list[list[Any]] = [
            [B("Run now", callback_data="wiz:sched_now")],
            [B("Schedule once", callback_data="wiz:sched_kind:once")],
            [B("Repeat daily", callback_data="wiz:sched_kind:daily")],
            [B("Repeat weekly", callback_data="wiz:sched_kind:weekly")],
        ]
        if kind == "weekly":
            day_rows = [
                B(
                    f"{CHECK if index == int(data.get('sched_day') or 0) else UNCHECK} {day}",
                    callback_data=f"wiz:sched_day:{index}",
                )
                for index, day in enumerate(WEEKDAYS)
            ]
            for index in range(0, 7, 4):
                rows.append(day_rows[index : index + 4])
        if data.get("schedule"):
            rows.append([B("Clear schedule", callback_data="wiz:sched_clear")])
        if data.get("sched_kind"):
            rows.append([B("Use this schedule", callback_data="wiz:sched_confirm")])
        rows.append([B("Back", callback_data="wiz:back"), B("Close", callback_data="wiz:close")])
        await self._render(state, text, M(rows))

    async def _build_config(
        self, user_id: int, state: ConversationState
    ) -> TransferConfig:
        data = state.data
        source = data.get("source")
        if not source:
            raise ValueError("Select a source chat first")
        destinations = [Destination.from_dict(item) for item in (data.get("destinations") or {}).values()]
        if not destinations:
            raise ValueError("Select at least one destination")
        options = TransferOptions.from_dict(data.get("options"))
        user_settings = await self.repos.settings.get(user_id)
        if options.caption.custom_caption is None and data.get("options", {}).get("caption", {}).get("custom_caption"):
            options.caption.custom_caption = user_settings.get("custom_caption")
        schedule = ScheduleSpec.from_dict(data.get("schedule"))
        config = TransferConfig(
            account_id=data.get("account_id") or "",
            source=ChatInfo.from_dict(source),
            destinations=destinations,
            mode=TransferMode.DOWNLOAD_UPLOAD,
            filter=FilterType(data.get("filter", "everything")),
            count=data.get("count"),
            start_id=data.get("start_id"),
            end_id=data.get("end_id"),
            options=options,
            delay_seconds=float(self.settings.default_delay_seconds if data.get("delay") is None else data["delay"]),
            schedule=schedule,
            title=data.get("title") or "",
            selected_message_ids=data.get("selected_message_ids"),
        )
        config.validate()
        return config

    async def _account_label(self, user_id: int, account_id: str) -> str:
        account = await self.repos.accounts.get(user_id, account_id)
        return account.get("label") if account else "missing account"

    async def _gateway(self, user_id: int, state: ConversationState):
        account_id = state.data.get("account_id")
        if not account_id:
            raise AccountError("Select a linked account first")
        return await self.accounts.get_gateway(user_id, account_id)

    async def _next(self, user_id: int, chat_id: int, state: ConversationState) -> None:
        step = state.data.get("step")
        if step == "account":
            if not state.data.get("account_id"):
                await self._render(
                    state,
                    "<b>Select an account first.</b>",
                    M([[B("Back", callback_data="wiz:back")]]),
                )
                return
            await self.repos.users.set_active_account(user_id, state.data["account_id"])
            state.data["step"] = "source_type"
        elif step == "source_confirm":
            state.data["step"] = "dest"
        elif step in {"dest", "dest_browse", "dest_saved"}:
            state.data["step"] = "dest_confirm"
        elif step == "dest_confirm":
            state.data["step"] = "range"
        elif step in {"range", "mode"}:
            state.data["step"] = "setup"
        elif step in {"setup", "filter", "options"}:
            state.data["step"] = "review"
        else:
            state.data["step"] = "account"
        await self.show(user_id, chat_id, state)

    async def _back(self, user_id: int, chat_id: int, state: ConversationState) -> None:
        step = state.data.get("step")
        data = state.data
        if step == "source_confirm":
            data["step"] = "source"
        elif step == "dest_confirm":
            data["step"] = "dest"
        elif step == "source_type":
            data["step"] = "account"
        elif step in {"source_browse", "source_saved"}:
            data["step"] = "source"
        elif step == "source":
            data["step"] = "source_type"
        elif step in {"dest_browse", "dest_saved"}:
            data["step"] = "dest"
        elif step == "dest":
            data["step"] = "source"
        elif step == "range":
            data["step"] = "dest"
        elif step in {"setup", "filter", "options", "mode"}:
            data["step"] = "range"
        elif step == "review":
            data["step"] = "setup"
        elif step in {"schedule", "sched_input"}:
            data["step"] = "setup"
        else:
            data["step"] = "account"
        await self.show(user_id, chat_id, state)

    async def handle_callback(
        self,
        user_id: int,
        chat_id: int,
        callback_id: str,
        data_str: str,
    ) -> bool:
        state = self.conversations.get(user_id)
        if not state or state.name != "wizard":
            return False
        parts = data_str.split(":")
        head = parts[0]
        if head == "wiz":
            action = parts[1] if len(parts) > 1 else ""
        elif head in {"src", "dst", "mode", "filt", "opt", "sched"}:
            action = head
            parts = ["wiz", head, *parts[1:]]
        else:
            return False
        data = state.data
        data["chat_id"] = chat_id
        try:
            if action == "noop":
                await self.sender.answer_callback(callback_id)
                return True
            if action == "start":
                # The main-menu button uses the same entry point as /transfer.
                await self.start_new(user_id, chat_id)
                await self.sender.answer_callback(callback_id)
                return True
            if action == "close":
                if state.card_message_id:
                    await self.sender.delete_message(chat_id, state.card_message_id)
                await self.accounts.cancel_login(user_id)
                self.conversations.clear(user_id)
                await self.sender.answer_callback(callback_id)
                return True
            if action == "acct":
                account_id = parts[2]
                if await self.repos.accounts.get(user_id, account_id):
                    data["account_id"] = account_id
                    await self.repos.users.set_active_account(user_id, account_id)
                await self.show(user_id, chat_id, state)
            elif action == "edit_menu":
                state.awaiting = None
                await self._render(state, "✎ <b>Edit transfer</b>\n\nWhich step would you like to change?",
                    M([[B("1. Source", callback_data="wiz:edit:source"), B("2. Destination", callback_data="wiz:edit:dest")],
                       [B("3. Range", callback_data="wiz:edit:range"), B("4. Transfer setup", callback_data="wiz:edit:setup")],
                       [B("5. Schedule", callback_data="wiz:edit:schedule")],
                       [B("Rename job", callback_data="wiz:edit:title"), B("Change message delay", callback_data="wiz:edit:delay")],
                       [B("Back", callback_data="wiz:review")]]))
            elif action == "edit":
                target = parts[2]
                if target in {"source", "dest", "range", "setup", "schedule"}:
                    data["step"] = target
                    await self.show(user_id, chat_id, state)
                elif target in {"title", "delay"}:
                    state.awaiting = "edit_" + target
                    prompt = "Send a job name (up to 50 characters)." if target == "title" else "Send the delay between messages in seconds (0–3600)."
                    await self._render(state, "✎ <b>Edit transfer</b>\n\n" + prompt, back_close("wiz:review"))
                else:
                    raise ValueError("Unknown transfer setting")
            elif action == "source_type":
                if parts[2] not in {"any", "pg", "pubg", "pc", "pubc"}:
                    raise ValueError("Unknown source type")
                data["source_type"] = parts[2]
                data["step"] = "source"
                await self.show(user_id, chat_id, state)
            elif action == "source_ok":
                if not data.get("source"):
                    raise ValueError("Choose a source first")
                data["step"] = "dest"
                await self.show(user_id, chat_id, state)
            elif action == "dest_change":
                data["step"] = "dest"
                await self.show(user_id, chat_id, state)
            elif action == "dest_ok":
                if not data.get("destinations"):
                    raise ValueError("Choose a destination first")
                data["step"] = "range"
                await self.show(user_id, chat_id, state)
            elif action == "dest_self":
                chat = await self._resolve_chat_info(user_id, state, "me")
                await self._add_destination(user_id, state, chat)
                data["step"] = "dest"
                await self.show(user_id, chat_id, state)
            elif action == "range_preset":
                data["selected_message_ids"] = None
                data["count"] = parse_int(parts[2], "Count", 1, 10000)
                data["start_id"] = data["end_id"] = None
                data["step"] = "setup"
                await self.show(user_id, chat_id, state)
            elif action == "range_ids":
                data["selected_message_ids"] = None
                data["count"] = data["start_id"] = data["end_id"] = None
                data["step"] = "range"
                state.awaiting = "range_start"
                await self._render(state, "№ <b>Custom Range</b>\n\nEnter the start message ID (smallest). Send a single positive number.", back_close("wiz:back"))
            elif action == "next":
                await self._next(user_id, chat_id, state)
            elif action == "back":
                await self._back(user_id, chat_id, state)
            elif action == "src_manual":
                state.data["step"] = "source"
                state.awaiting = "source_manual"
                await self._render(
                    state,
                    "<b>Source chat</b>\n\nSend a link, @username, or numeric chat ID. "
                    "You can also forward a message from the chat.",
                    M([[B("Back", callback_data="wiz:back"), B("Close", callback_data="wiz:close")]]),
                )
            elif action == "src_forward":
                state.data["step"] = "source"
                state.awaiting = "source_forward"
                await self._render(
                    state,
                    "<b>Source chat</b>\n\nForward any message from the source chat.",
                    M([[B("Back", callback_data="wiz:back"), B("Close", callback_data="wiz:close")]]),
                )
            elif action == "src_browse":
                data.pop("browse_loaded", None)
                await self._render_source_browse(user_id, chat_id, state)
            elif action == "src_mine":
                data["source_browse_mode"] = "mine"
                data["browse_page"] = 0
                await self._render_source_browse(user_id, chat_id, state)
            elif action == "src_saved":
                await self._render_source_saved(user_id, chat_id, state)
            elif action == "src_page":
                data["browse_page"] = int(parts[2])
                await self._render_source_list(state, title="Choose a source chat")
            elif action == "src_pick":
                items = data.get("browse") or []
                index = int(parts[2])
                if 0 <= index < len(items):
                    self._validate_source_type(state, ChatInfo.from_dict(items[index]))
                    data["source"] = items[index]
                    data.pop("start_id", None)
                    data.pop("end_id", None)
                    data.pop("selected_message_ids", None)
                    data.pop("count", None)
                    data["step"] = "source_confirm"
                    await self.show(user_id, chat_id, state)
            elif action == "dest_browse":
                data["dest_browse_mode"] = "all"
                await self._render_dest_browse(user_id, chat_id, state)
            elif action == "dest_mine":
                data["dest_browse_mode"] = "mine"
                await self._render_dest_browse(user_id, chat_id, state)
            elif action == "dest_saved":
                await self._render_dest_saved(user_id, chat_id, state)
            elif action == "dest_page":
                data["dest_page"] = int(parts[2])
                await self._render_dest_list(state, title="Choose destinations")
            elif action == "dest_toggle":
                chat_id_value = int(parts[2])
                selected = data.setdefault("destinations", {})
                key = str(chat_id_value)
                if key in selected:
                    selected.pop(key, None)
                else:
                    item = next(
                        (candidate for candidate in data.get("dest_browse") or [] if int(candidate["chat_id"]) == chat_id_value),
                        None,
                    )
                    if item:
                        selected[key] = {
                            "chat_id": chat_id_value,
                            "title": item.get("title") or str(chat_id_value),
                            "username": item.get("username"),
                        }
                await self._render_dest_list(state, title="Choose destinations")
            elif action == "dest_manual":
                state.data["step"] = "dest"
                state.awaiting = "dest_manual"
                await self._render(
                    state,
                    "<b>Destinations</b>\n\nSend one or more links, @usernames, or numeric chat IDs, "
                    "separated by commas or new lines.",
                    M([[B("Back", callback_data="wiz:back"), B("Close", callback_data="wiz:close")]]),
                )
            elif action == "range_latest":
                data["selected_message_ids"] = None
                state.data["step"] = "range"
                state.data["count"] = None
                state.data["start_id"] = None
                state.data["end_id"] = None
                state.awaiting = "range_count"
                await self._render(
                    state,
                    "№ <b>Latest messages</b>\n\nHow many matching messages should be downloaded? Send a number from 1 to 10000.",
                    M([[B("Back", callback_data="wiz:back"), B("Close", callback_data="wiz:close")]]),
                )
            elif action == "range_custom":
                data["selected_message_ids"] = None
                state.data["step"] = "range"
                state.data["count"] = None
                state.data["start_id"] = None
                state.data["end_id"] = None
                state.awaiting = "range_start"
                await self._render(
                    state,
                    "↔ <b>Message range</b>\n\nSend the start message link from the selected source chat.",
                    M([[B("Back", callback_data="wiz:back"), B("Close", callback_data="wiz:close")]]),
                )
            elif action == "mode":
                # Keep stale mode keyboards harmless while exposing one mode only.
                data["mode"] = TransferMode.DOWNLOAD_UPLOAD.value
                await self._render_setup(user_id, chat_id, state)
            elif action == "filter":
                data["filter"] = FilterType(parts[2]).value
                await self._render_setup(user_id, chat_id, state)
            elif action == "opt":
                if parts[2] == "caption_custom" and not (await self.repos.settings.get(user_id)).get("custom_caption"):
                    raise ValueError("Save a custom caption in Settings first")
                await self._toggle_option(user_id, state, parts[2])
                await self._render_setup(user_id, chat_id, state)
            elif action == "thumb":
                options = TransferOptions.from_dict(data.get("options"))
                options.select_thumbnail_mode(parts[2])
                data["options"] = options.to_dict()
                await self._render_setup(user_id, chat_id, state)
            elif action == "setup_done":
                data["step"] = "schedule"
                await self._render_schedule(user_id, chat_id, state)
            elif action == "sched_now":
                data["schedule"] = None
                data["step"] = "review"
                await self._render_review(user_id, chat_id, state)
            elif action == "review":
                await self._render_review(user_id, chat_id, state)
            elif action == "run":
                await self._run_now(user_id, chat_id, state)
            elif action == "save":
                await self._save_job(user_id, chat_id, state)
            elif action == "schedule":
                data["step"] = "schedule"
                await self._render_schedule(user_id, chat_id, state)
            elif action == "sched_kind":
                kind = parts[2]
                data["sched_kind"] = kind
                if kind == "once":
                    state.awaiting = "sched_once"
                else:
                    state.awaiting = "sched_time"
                await self._render_schedule(user_id, chat_id, state)
            elif action == "sched_day":
                data["sched_day"] = int(parts[2])
                await self._render_schedule(user_id, chat_id, state)
            elif action == "sched_clear":
                data["schedule"] = None
                data["sched_kind"] = None
                data["sched_time"] = None
                data["sched_run_at"] = None
                await self._render_schedule(user_id, chat_id, state)
            elif action == "sched_confirm":
                await self._confirm_schedule(user_id, chat_id, state)
            else:
                return False
        except Exception as exc:
            log.warning("wizard callback failed", extra={"user_id": user_id, "action": action})
            await self.sender.answer_callback(callback_id, str(exc)[:180], alert=True)
            return True
        await self.sender.answer_callback(callback_id)
        return True

    async def _toggle_option(
        self, user_id: int, state: ConversationState, key: str
    ) -> None:
        data = state.data
        options = TransferOptions.from_dict(data.get("options"))
        settings_doc = await self.repos.settings.get(user_id)
        if key == "caption_source":
            options.caption.preserve_source = not options.caption.preserve_source
        elif key == "caption_custom":
            if options.caption.custom_caption:
                options.caption.custom_caption = None
            else:
                saved = settings_doc.get("custom_caption")
                if not saved:
                    return
                options.caption.custom_caption = sanitize_custom_caption(saved)
        elif key == "hide_header":
            options.hide_forward_header = not options.hide_forward_header
        elif key == "preserve_thumb":
            options.select_thumbnail_mode(
                "none" if options.selected_thumbnail_mode == "preserve" else "preserve"
            )
        elif key == "generate_thumb":
            options.select_thumbnail_mode(
                "none" if options.selected_thumbnail_mode == "first_frame" else "first_frame"
            )
        elif key == "fallback":
            options.fallback_to_reupload = not options.fallback_to_reupload
        elif key == "reply_mapping":
            options.reply_mapping = not options.reply_mapping
        elif key == "parallel":
            options.parallel_transfer = not options.parallel_transfer
        data["options"] = options.to_dict()

    async def _run_now(
        self, user_id: int, chat_id: int, state: ConversationState
    ) -> None:
        try:
            config = await self._build_config(user_id, state)
            await self.engine.start(config, user_id, report_chat_id=chat_id)
        except Exception as exc:
            await self._render(
                state,
                f"<b>Could not start</b>\n\n{html_escape(str(exc))}",
                M([[B("Back", callback_data="wiz:back")], [B("Close", callback_data="wiz:close")]]),
                allow_during_flood=self.sender.busy,
            )
            return
        await self._complete_setup(
            user_id, state, "<b>Transfer queued</b>\n\nUse the progress card or Status to follow this transfer.",
            M([[B("Status", callback_data="menu:status")]]),
        )

    async def _save_job(
        self, user_id: int, chat_id: int, state: ConversationState
    ) -> None:
        try:
            config = await self._build_config(user_id, state)
            schedule = config.schedule
            next_run = schedule.next_run_after(utcnow()) if schedule else None
            job_id = await self.repos.jobs.save(
                user_id,
                config,
                job_id=state.data.get("job_id"),
                next_run_at=next_run,
                enabled=True,
            )
        except Exception as exc:
            await self._render(
                state,
                f"<b>Could not save</b>\n\n{html_escape(str(exc))}",
                M([[B("Back", callback_data="wiz:back")], [B("Close", callback_data="wiz:close")]]),
            )
            return
        job = await self.repos.jobs.get(user_id, job_id)
        await self._complete_setup(
            user_id, state,
            fmt.job_details_text(job) if job else "<b>Job saved.</b>",
            M([[B("Open jobs", callback_data="menu:jobs")]]),
        )

    async def _confirm_schedule(
        self, user_id: int, chat_id: int, state: ConversationState
    ) -> None:
        data = state.data
        kind = data.get("sched_kind")
        settings_doc = await self.repos.settings.get(user_id)
        tz_name = settings_doc.get("timezone") or "UTC"
        if not kind:
            return
        if kind == "once":
            raw = data.get("sched_run_at")
            if not raw:
                state.awaiting = "sched_once"
                await self._render_schedule(user_id, chat_id, state)
                return
            schedule = ScheduleSpec(
                kind="once", timezone=tz_name, run_at=self._parse_local_datetime(raw, tz_name)
            )
        else:
            hhmm = data.get("sched_time")
            if not hhmm:
                state.awaiting = "sched_time"
                await self._render_schedule(user_id, chat_id, state)
                return
            schedule = ScheduleSpec(
                kind=kind,
                timezone=tz_name,
                weekday=int(data.get("sched_day") or 0) if kind == "weekly" else None,
                time_utc=hhmm,
            )
        data["schedule"] = schedule.to_dict()
        data["step"] = "review"
        await self._render_review(user_id, chat_id, state)

    def _parse_local_datetime(self, raw: str, tz_name: str) -> datetime:
        try:
            tz = ZoneInfo(tz_name)
        except (ZoneInfoNotFoundError, ValueError):
            tz = timezone.utc
        text = raw.strip()
        try:
            parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
        except ValueError:
            parsed = datetime.strptime(text, "%Y-%m-%d %H:%M")
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=tz)
        return parsed.astimezone(timezone.utc)

    async def _complete_setup(
        self, user_id: int, state: ConversationState, text: str, keyboard: M
    ) -> None:
        # The operation has already succeeded. Retire setup actions even when
        # Telegram temporarily prevents the confirmation from being shown.
        state.name = "notice"
        state.awaiting = None
        keyboard = M([*keyboard.inline_keyboard, [
            B("Main menu", callback_data="menu:main"),
            B("Close", callback_data="menu:close"),
        ]])
        if await self._render(state, text, keyboard):
            self.conversations.clear(user_id)

    async def handle_text(
        self,
        user_id: int,
        chat_id: int,
        text: str,
        *,
        message_id: int | None = None,
    ) -> bool:
        state = self.conversations.get(user_id)
        if not state or state.name != "wizard" or not state.awaiting:
            return False
        data = state.data
        data["chat_id"] = chat_id
        awaiting = state.awaiting
        state.awaiting = None
        try:
            if awaiting == "edit_title":
                title = text.strip()
                if not title or len(title) > 50:
                    raise ValueError("Use a name with 1 to 50 characters")
                data["title"] = title
                if data.pop("save_after_name", False):
                    await self._save_job(user_id, chat_id, state)
                else:
                    await self._render_review(user_id, chat_id, state)
            elif awaiting == "edit_delay":
                import math
                delay = float(text.strip())
                if not math.isfinite(delay) or not 0 <= delay <= 3600:
                    raise ValueError("Delay must be between 0 and 3600 seconds")
                data["delay"] = delay
                await self._render_review(user_id, chat_id, state)
            elif awaiting == "source_manual":
                await self._set_source_from_input(user_id, chat_id, state, text.strip())
            elif awaiting == "dest_manual":
                await self._add_destinations(user_id, chat_id, state, text)
            elif awaiting == "range_count":
                count = parse_int(text, "Count", 1, 10000)
                data["count"] = count
                data["start_id"] = None
                data["end_id"] = None
                data["step"] = "setup"
                await self.show(user_id, chat_id, state)
            elif awaiting == "range_start":
                message_id = await self._source_message_id(user_id, state, text)
                data["start_id"] = message_id
                data["selected_message_ids"] = None
                state.awaiting = "range_end"
                await self._render(
                    state,
                    f"↔ <b>Message range</b>\n\nStart link received (message {message_id}).\n\nNow send the end message link from the same source chat.",
                    M([[B("Back", callback_data="wiz:back"), B("Close", callback_data="wiz:close")]]),
                )
            elif awaiting == "range_end":
                message_id = await self._source_message_id(user_id, state, text)
                start = int(data.get("start_id") or 1)
                data["start_id"], data["end_id"] = min(start, message_id), max(start, message_id)
                data["count"] = None
                data["step"] = "setup"
                await self.show(user_id, chat_id, state)
            elif awaiting == "sched_once":
                data["sched_run_at"] = text.strip()
                await self._render_schedule(user_id, chat_id, state)
            elif awaiting == "sched_time":
                parts = text.strip().replace(".", ":").split(":")
                if len(parts) != 2:
                    raise ValueError("Time must look like 14:30")
                hour = parse_int(parts[0], "Hour", 0, 23)
                minute = parse_int(parts[1], "Minute", 0, 59)
                data["sched_time"] = f"{hour:02d}:{minute:02d}"
                await self._render_schedule(user_id, chat_id, state)
        except Exception as exc:
            state.awaiting = awaiting
            await self.sender.send_message(
                chat_id,
                f"<b>Input needs attention</b>\n\n{html_escape(str(exc))}",
            )
            return True
        if message_id and awaiting in {"source_manual", "dest_manual"}:
            await self.sender.delete_message(chat_id, message_id)
        return True

    async def handle_forwarded(
        self, user_id: int, chat_id: int, message: Any
    ) -> bool:
        state = self.conversations.get(user_id)
        if not state or state.name != "wizard":
            return False
        data = state.data
        data["chat_id"] = chat_id
        awaiting = state.awaiting
        if awaiting not in {"source_forward", "source_manual", "dest_manual", "range_start", "range_end"}:
            return False
        state.awaiting = None
        origin = getattr(message, "forward_origin", None)
        origin_chat = getattr(origin, "chat", None) or getattr(origin, "sender_chat", None)
        origin_user = getattr(origin, "sender_user", None)
        message_id = getattr(origin, "message_id", None)
        try:
            if awaiting in {"source_forward", "source_manual"}:
                if origin_chat is not None:
                    chat = await self._resolve_chat_info(user_id, state, int(origin_chat.id))
                elif origin_user is not None:
                    chat = await self._resolve_chat_info(user_id, state, int(origin_user.id))
                else:
                    raise ValueError("This message hides its original chat; send a link instead")
                data["source"] = chat.to_dict()
                data.pop("count", None)
                data.pop("start_id", None)
                data.pop("end_id", None)
                data["step"] = "source_confirm"
                await self.show(user_id, chat_id, state)
            elif awaiting == "dest_manual":
                if origin_chat is None:
                    raise ValueError("This message hides its original chat; send a link instead")
                chat = await self._resolve_chat_info(user_id, state, int(origin_chat.id))
                await self._add_destination(user_id, state, chat)
                data["step"] = "dest"
                await self.show(user_id, chat_id, state)
            else:
                if origin_chat is None:
                    raise ValueError("This forward hides its original source. Send the original message link instead.")
                if int(origin_chat.id) != int(data["source"]["chat_id"]):
                    raise ValueError("That message is from a different chat than the selected source")
                if not message_id:
                    raise ValueError("Could not read the message ID")
                if awaiting == "range_start":
                    data["start_id"] = int(message_id)
                    state.awaiting = "range_end"
                    await self._render(
                        state,
                        f"↔ <b>Message range</b>\n\nStart link received (message {message_id}).\n\nNow forward or send the end message from the same source chat.",
                        M([[B("Back", callback_data="wiz:back"), B("Close", callback_data="wiz:close")]]),
                    )
                else:
                    start = int(data.get("start_id") or 1)
                    data["start_id"], data["end_id"] = min(start, int(message_id)), max(start, int(message_id))
                    data["count"] = None
                    data["step"] = "setup"
                    await self.show(user_id, chat_id, state)
        except Exception as exc:
            state.awaiting = awaiting
            await self.sender.send_message(chat_id, f"<b>Input needs attention</b>\n\n{html_escape(str(exc))}")
            return True
        if awaiting in {"source_forward", "source_manual", "dest_manual"}:
            input_id = getattr(message, "id", None)
            if input_id:
                await self.sender.delete_message(chat_id, input_id)
        return True

    async def _parse_message_id(self, text: str) -> int:
        raw = (text or "").strip()
        ref = parse_chat_ref(raw)
        if ref.message_id:
            return int(ref.message_id)
        if raw.isdigit() and int(raw) > 0:
            return int(raw)
        raise ValueError("Send a message ID or a full message link")

    async def _source_message_id(self, user_id: int, state: ConversationState, text: str) -> int:
        raw = text.strip()
        if raw.isdigit():
            return parse_int(raw, "Message ID", 1, 2147483647)
        from tgtransfer.bot.saved_commands import parse_message_link

        link = parse_message_link(raw)
        source = state.data["source"]
        if isinstance(link.reference, int):
            chat_id = link.reference
        elif str(source.get("username") or "").casefold() == link.reference.casefold():
            chat_id = int(source["chat_id"])
        else:
            chat = await self._resolve_chat_info(user_id, state, link.reference)
            chat_id = chat.chat_id
        if chat_id != int(source["chat_id"]):
            raise ValueError("That message is from a different chat than the selected source")
        return link.message_id

    async def _set_source_from_input(
        self, user_id: int, chat_id: int, state: ConversationState, text: str
    ) -> None:
        ref = parse_chat_ref(text)
        chat = await self._resolve_chat_info(user_id, state, ref.value)
        self._validate_source_type(state, chat)
        state.data["source"] = chat.to_dict()
        state.data.pop("selected_message_ids", None)
        state.data.pop("count", None)
        state.data.pop("start_id", None)
        state.data.pop("end_id", None)
        state.data["step"] = "source_confirm"
        await self.show(user_id, chat_id, state)

    async def _resolve_chat_info(
        self, user_id: int, state: ConversationState, reference: Any
    ) -> ChatInfo:
        gateway = await self._gateway(user_id, state)
        return await gateway.resolve_chat(reference)

    async def _add_destinations(
        self, user_id: int, chat_id: int, state: ConversationState, text: str
    ) -> None:
        parts = [part for part in text.replace("\n", ",").split(",") if part.strip()]
        if not parts:
            raise ValueError("Send at least one chat")
        gateway = await self._gateway(user_id, state)
        for part in parts:
            ref = parse_chat_ref(part)
            chat = await gateway.resolve_chat(ref.value)
            await self._add_destination(user_id, state, chat)
        state.data["step"] = "dest"
        await self.show(user_id, chat_id, state)

    async def _add_destination(
        self, user_id: int, state: ConversationState, chat: ChatInfo
    ) -> None:
        source = state.data.get("source") or {}
        if source and int(source.get("chat_id")) == chat.chat_id:
            raise ValueError("Source and destination cannot be the same chat")
        selected = state.data.setdefault("destinations", {})
        selected[str(chat.chat_id)] = Destination(
            chat_id=chat.chat_id, title=chat.title, username=chat.username
        ).to_dict()

    async def contact_text(self, user_id: int) -> tuple[str, M | None]:
        return fmt.unauthorized_text(self.access.contact_url()), contact_keyboard(self.access.contact_url())
