from __future__ import annotations

from typing import Any

from pyrogram import raw


def install_pyrofork_messages_topics_compat() -> None:
    messages_type = raw.types.messages.Messages
    original_init = messages_type.__init__
    if getattr(original_init, "_tgtransfer_topics_compat", False):
        return

    def init_with_default_topics(
        self: Any,
        *,
        messages: list[Any],
        chats: list[Any],
        users: list[Any],
        topics: list[Any] | None = None,
    ) -> None:
        original_init(
            self,
            messages=messages,
            topics=[] if topics is None else topics,
            chats=chats,
            users=users,
        )

    setattr(init_with_default_topics, "_tgtransfer_topics_compat", True)
    setattr(messages_type, "__init__", init_with_default_topics)
