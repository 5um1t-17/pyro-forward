"""Reply to user-uploaded media with the saved caption, as in the reference UI.

This attachment response uses Telegram file IDs, outside account transfer modes.
The linked-account downloader and /dw and /batch flows are not involved.
"""
from __future__ import annotations
import asyncio
import logging
from pyrogram import enums
from pyrogram.types import InputMediaPhoto, InputMediaVideo, InputMediaDocument, InputMediaAudio
from tgtransfer.transfer.captions import entities_to_html, sanitize_custom_caption, telegram_text_length

log = logging.getLogger(__name__)


class MediaEcho:
    source_lifetime = 60
    reply_lifetime = 180

    def __init__(self, sender, repos, *, settle=0.7, sleep=None):
        self.sender, self.repos, self.settle = sender, repos, settle
        self.sleep = sleep or asyncio.sleep
        self.pending, self.workers, self.last_seen = {}, {}, {}
        self.deletions = set()
        self.closed = False

    async def enqueue(self, user_id, chat_id, message):
        if self.closed:
            return
        self.pending.setdefault(user_id, []).append((chat_id, message))
        self.last_seen[user_id] = asyncio.get_running_loop().time()
        if user_id not in self.workers:
            self.workers[user_id] = asyncio.create_task(self._drain(user_id))

    async def _drain(self, user_id):
        try:
            await self.sleep(self.settle)
            while self.pending.get(user_id):
                quiet_for = asyncio.get_running_loop().time() - self.last_seen.get(user_id, 0)
                if quiet_for < self.settle:
                    await self.sleep(self.settle - quiet_for)
                    continue
                queue = self.pending[user_id]
                queue.sort(key=lambda item: item[1].id)
                chat_id, first = queue[0]
                group = getattr(first, "media_group_id", None)
                selected = [entry for entry in queue if entry[0] == chat_id and
                            (entry[1].id == first.id or (group and getattr(entry[1], "media_group_id", None) == group))]
                selected_ids = {item.id for _, item in selected}
                self.pending[user_id] = [entry for entry in queue if entry[1].id not in selected_ids]
                try:
                    await self.send(user_id, chat_id, [item for _, item in selected])
                except asyncio.CancelledError:
                    raise
                except Exception:
                    log.exception("direct media response failed")
        finally:
            self.workers.pop(user_id, None)
            if not self.pending.get(user_id):
                self.pending.pop(user_id, None)
                self.last_seen.pop(user_id, None)

    @staticmethod
    def media(message):
        for name, constructor in (("photo", InputMediaPhoto), ("video", InputMediaVideo),
                                  ("audio", InputMediaAudio), ("document", InputMediaDocument),
                                  ("animation", None)):
            item = getattr(message, name, None)
            if item and getattr(item, "file_id", None):
                return item.file_id, constructor
        return None, None

    async def send(self, user_id, chat_id, messages):
        saved = sanitize_custom_caption((await self.repos.settings.get(user_id)).get("custom_caption"))
        if not saved:
            return
        messages = sorted(messages, key=lambda m: m.id)
        entries, overflow = [], False
        for index, message in enumerate(messages):
            file_id, constructor = self.media(message)
            if not file_id:
                continue
            source = entities_to_html(getattr(message, "caption", None) or "", getattr(message, "caption_entities", None))
            caption = (source + "\n\n" if source else "") + saved if index == 0 else source
            if telegram_text_length(caption, "html") > 1024:
                caption, overflow = source, True
            entries.append((message, file_id, constructor, caption))
        if not entries:
            return
        outputs = []
        if len(entries) > 1 and all(entry[2] is not None for entry in entries):
            for index in range(0, len(entries), 10):
                media = [constructor(file_id, caption=caption, parse_mode=enums.ParseMode.HTML)
                         for _, file_id, constructor, caption in entries[index:index+10]]
                sent = await self.sender.send_media(chat_id, media=media)
                if not sent:
                    return  # Original media is retained when the reply fails.
                outputs.extend(sent if isinstance(sent, list) else [sent])
        else:
            for _, file_id, _, caption in entries:
                sent = await self.sender.send_media(chat_id, file_id=file_id, caption=caption)
                if not sent:
                    return
                outputs.append(sent)
        if overflow:
            sent = await self.sender.send_message(chat_id, saved)
            if sent:
                outputs.append(sent)
        for ids, delay in (([message.id for message, *_ in entries], self.source_lifetime),
                           ([item.id for item in outputs], self.reply_lifetime)):
            task = asyncio.create_task(self._delete_later(chat_id, ids, delay))
            self.deletions.add(task)
            task.add_done_callback(self.deletions.discard)

    async def _delete_later(self, chat_id, ids, delay):
        await self.sleep(delay)
        remaining = list(ids)
        for attempt in range(5):
            remaining = [mid for mid in remaining if not await self.sender.delete_message(chat_id, mid)]
            if not remaining:
                return
            await self.sleep(min(60, 5 * (attempt + 1)))
        log.warning("could not remove all direct-media messages after expiry")

    async def shutdown(self):
        self.closed = True
        tasks = list(self.workers.values()) + list(self.deletions)
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        self.pending.clear()
        self.last_seen.clear()
        self.workers.clear()
        self.deletions.clear()
