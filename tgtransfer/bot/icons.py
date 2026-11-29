"""Small, plain button builder for bot navigation."""
from __future__ import annotations

import re

from pyrogram.types import InlineKeyboardButton


def button(text: str, *, callback_data=None, url=None, **kwargs) -> InlineKeyboardButton:
    """Remove legacy decorative prefixes while preserving selection state."""
    label = text.strip()
    if label.startswith("✓ "):
        label = "[x] " + label[2:]
    elif label.startswith("☐ "):
        label = "[ ] " + label[2:]
    label = re.sub(r'^(?:[^\w\d\[]+\s+)+', '', label)
    label = re.sub(r'\s+[✓○]$', '', label)
    return InlineKeyboardButton(label, callback_data=callback_data, url=url, **kwargs)
