"""Retry report selections through the existing bounded download pipeline."""
from __future__ import annotations

import hashlib
from pyrogram.types import InlineKeyboardMarkup as M
from tgtransfer.bot.icons import button as B
from tgtransfer.transfer.models import TransferConfig
from tgtransfer.utils import html_escape


def selectable_items(items):
    permanent = ("already transferred", "duplicate protection", "did not match", "filtered", "no text or media", "deleted or inaccessible", "messageidinvalid", "message_id_invalid", "self-destructing")
    result = {}
    for item in items:
        get = item.get if isinstance(item, dict) else lambda key, default=None: getattr(item, key, default)
        reason = str(get("reason", ""))
        mid = int(get("message_id", 0))
        if mid > 0 and not any(part in reason.casefold() for part in permanent):
            result[mid] = {"message_id": mid, "reason": reason, "link": get("link", "")}
    return [result[mid] for mid in sorted(result)]


def retryable_ids(items):
    transient = ("failed", "timeout", "timed out", "network", "connection", "floodwait", "reference", "retry", "rpcerror")
    return [item["message_id"] for item in selectable_items(items)
            if any(part in item["reason"].casefold() for part in transient)]


class ReportRetries:
    def __init__(self, repos, engine, sender):
        self.repos, self.engine, self.sender = repos, engine, sender
        self.selections = {}

    async def handle(self, user_id, chat_id, callback, parts):
        action = parts[1] if len(parts) > 1 else ""
        run_id = parts[2] if len(parts) > 2 else ""
        run = await self.repos.runs.get(run_id)
        if (
            not run
            or run.user_id != user_id
            or run.workflow not in {"transfer", "batch"}
            or (run.report_chat_id or run.user_id) != chat_id
            or not run.status.terminal
        ):
            await self.sender.answer_callback(callback.id, "This transfer report is unavailable.", alert=True)
            return
        items = selectable_items(run.skipped_items)
        if run.workflow == "batch":
            retryable = set(retryable_ids(run.skipped_items))
            items = [item for item in items if item["message_id"] in retryable]
        valid = {item["message_id"] for item in items}
        key = (user_id, run_id)
        if key not in self.selections:
            if len(self.selections) >= 100:
                self.selections.pop(next(iter(self.selections)))
            self.selections[key] = set()
        selected = self.selections[key]
        if action in {"auto", "run"}:
            ids = retryable_ids(run.skipped_items) if action == "auto" else sorted(selected & valid)
            if not ids:
                await self.sender.answer_callback(callback.id, "Choose at least one message to retry.", alert=True)
                return
            config = TransferConfig.from_dict(run.config.to_dict()).force_download_upload()
            config.count = None
            config.start_id, config.end_id = min(ids), max(ids)
            config.selected_message_ids = ids
            config.schedule = None
            config.validate()
            field = "report_retry_" + hashlib.sha256(str(ids).encode()).hexdigest()[:16]
            claim = await self.repos.runs.col.update_one({"run_id": run_id, "user_id": user_id, field: {"$ne": True}}, {"$set": {field: True}})
            if not claim.modified_count:
                await self.sender.answer_callback(callback.id, "This selection has already been queued.", alert=True)
                return
            try:
                child_id = await self.engine.start(
                    config, user_id, report_chat_id=chat_id, workflow=run.workflow
                )
            except Exception:
                await self.repos.runs.col.update_one({"run_id": run_id}, {"$unset": {field: ""}})
                raise
            self.selections.pop(key, None)
            await self.sender.send_message(chat_id, f"Retry queued for {len(ids)} selected message(s). Task <code>{child_id}</code> uses Download Mode.")
            await self.sender.answer_callback(callback.id)
            return
        page = max(0, int(parts[3])) if len(parts) > 3 else 0
        if action == "toggle":
            mid = int(parts[4]) if len(parts) > 4 else 0
            if mid not in valid:
                await self.sender.answer_callback(callback.id, "That message is not part of this report.", alert=True)
                return
            selected.symmetric_difference_update({mid})
        elif action not in {"select", "page"}:
            await self.sender.answer_callback(callback.id, "This retry action is unavailable.", alert=True)
            return
        pages = max(1, (len(items) + 7) // 8)
        page = min(page, pages - 1)
        lines = [f"↻ <b>Select messages to retry</b> · {page+1}/{pages}", "Tap a message to select or deselect it. Successful messages and duplicates are excluded.", ""]
        rows = []
        for item in items[page*8:(page+1)*8]:
            mid = item["message_id"]
            lines.append(f"Message {mid}: {html_escape(item['reason'][:180])}")
            rows.append([B(f"{'✓ ' if mid in selected else '☐ '}Message {mid}", callback_data=f"retry:toggle:{run_id}:{page}:{mid}")])
        if pages > 1:
            rows.append([B("Previous", callback_data=f"retry:page:{run_id}:{max(0,page-1)}"),B("Next", callback_data=f"retry:page:{run_id}:{min(pages-1,page+1)}")])
        rows.extend([[B(f"Retry selected · {len(selected)}", callback_data=f"retry:run:{run_id}")], [B("Main menu",callback_data="menu:main"), B("Close",callback_data="menu:close")]])
        markup = M(rows)
        if not callback.message or not await self.sender.edit_message_text(chat_id, callback.message.id, "\n\n".join(lines), reply_markup=markup):
            await self.sender.send_message(chat_id,"\n\n".join(lines),reply_markup=markup)
        await self.sender.answer_callback(callback.id)
