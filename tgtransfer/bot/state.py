from __future__ import annotations

import copy
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from tgtransfer.utils import utcnow


@dataclass
class ConversationState:
    name: str
    data: dict[str, Any] = field(default_factory=dict)
    awaiting: str | None = None
    prompt_ids: list[int] = field(default_factory=list)
    card_message_id: int | None = None
    updated_at: datetime = field(default_factory=utcnow)
    rendered_data: dict[str, Any] | None = None
    rendered_awaiting: str | None = None
    render_failed: bool = False

    def clone_data(self) -> dict[str, Any]:
        return copy.deepcopy(self.data)


class ConversationManager:
    def __init__(self):
        self._states: dict[int, ConversationState] = {}

    def get(self, user_id: int) -> ConversationState | None:
        return self._states.get(user_id)

    def set(self, user_id: int, state: ConversationState) -> None:
        state.updated_at = utcnow()
        self._states[user_id] = state

    def clear(self, user_id: int) -> ConversationState | None:
        return self._states.pop(user_id, None)

    def is_waiting_for_text(self, user_id: int) -> bool:
        state = self._states.get(user_id)
        return bool(state and state.awaiting)

    def set_awaiting(self, user_id: int, awaiting: str | None) -> None:
        state = self._states.get(user_id)
        if state:
            state.awaiting = awaiting
            state.updated_at = utcnow()

    def add_prompt(self, user_id: int, message_id: int | None) -> None:
        if not message_id:
            return
        state = self._states.get(user_id)
        if state:
            state.prompt_ids.append(message_id)

    def pop_prompts(self, user_id: int) -> list[int]:
        state = self._states.get(user_id)
        if not state:
            return []
        prompts = list(state.prompt_ids)
        state.prompt_ids.clear()
        return prompts
