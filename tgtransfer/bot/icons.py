"""Shared inline-keyboard builder with per-screen Telegram button colors."""
from __future__ import annotations

import hashlib
import re
from contextlib import contextmanager
from contextvars import ContextVar
from typing import Iterator

from pyrogram.enums import ButtonStyle
from pyrogram.types import InlineKeyboardButton, InlineKeyboardMarkup


_BUTTON_STYLE_SCOPE: ContextVar[str] = ContextVar("tgtransfer_button_style_scope", default="default")
_BUTTON_STYLE_MATRIX: ContextVar[tuple[tuple[ButtonStyle | None, ...], ...] | None] = ContextVar(
    "tgtransfer_button_style_matrix", default=None
)


def button_style_matrix(markup) -> tuple[tuple[ButtonStyle | None, ...], ...] | None:
    """Read the current style pattern from a Pyrogram or Telegram message keyboard."""
    rows = getattr(markup, "inline_keyboard", None)
    if rows is None:
        rows = getattr(markup, "rows", None)
        if rows is not None:
            rows = [getattr(row, "buttons", ()) for row in rows]
    if rows is None:
        return None
    matrix = tuple(tuple(getattr(item, "style", None) for item in row) for row in rows)
    return matrix or None


@contextmanager
def button_style_scope(
    scope: str,
    *,
    existing_styles: tuple[tuple[ButtonStyle | None, ...], ...] | None = None,
) -> Iterator[None]:
    """Keep the style pattern stable while the same message keyboard is edited."""
    scope_token = _BUTTON_STYLE_SCOPE.set(str(scope))
    styles_token = _BUTTON_STYLE_MATRIX.set(existing_styles)
    try:
        yield
    finally:
        _BUTTON_STYLE_MATRIX.reset(styles_token)
        _BUTTON_STYLE_SCOPE.reset(scope_token)


def _style_for_position(scope: str, row: int, column: int) -> ButtonStyle:
    seed = f"{scope}\0{row}\0{column}".encode("utf-8", errors="replace")
    value = hashlib.blake2s(seed, digest_size=1).digest()[0]
    return ButtonStyle.SUCCESS if value & 1 else ButtonStyle.DANGER


def markup(inline_keyboard, *, style_scope: str | None = None, force_reply: bool | None = None) -> InlineKeyboardMarkup:
    """Build a styled keyboard, retaining its colors for later edits."""
    scope = _BUTTON_STYLE_SCOPE.get() if style_scope is None else str(style_scope)
    previous = None if style_scope is not None else _BUTTON_STYLE_MATRIX.get()
    selected_styles = []
    for row_index, row in enumerate(inline_keyboard):
        selected_row = []
        for column_index, item in enumerate(row):
            if getattr(item, "style", None) is None:
                prior_style = (
                    previous[row_index][column_index]
                    if previous and row_index < len(previous) and column_index < len(previous[row_index])
                    else None
                )
                item.style = prior_style or _style_for_position(scope, row_index, column_index)
            selected_row.append(item.style)
        selected_styles.append(tuple(selected_row))
    result = InlineKeyboardMarkup(inline_keyboard, force_reply=force_reply)
    result._tgtransfer_style_scope = scope
    result._tgtransfer_style_matrix = tuple(selected_styles)
    return result


def button(text: str, *, callback_data=None, url=None, **kwargs) -> InlineKeyboardButton:
    """Normalize legacy decorative prefixes while preserving selection state."""
    label = text.strip()
    if label.startswith("✓ "):
        label = "[x] " + label[2:]
    elif label.startswith("☐ "):
        label = "[ ] " + label[2:]
    label = re.sub(r'^(?:[^\w\d\[]+\s+)+', '', label)
    label = re.sub(r'\s+[✓○]$', '', label)
    return InlineKeyboardButton(label, callback_data=callback_data, url=url, **kwargs)
