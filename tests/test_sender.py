from __future__ import annotations

import pytest
from pyrogram import errors

from tgtransfer.bot.sender import SafeBotSender
from tgtransfer.utils import utcnow


@pytest.mark.asyncio
async def test_short_bot_floodwait_does_not_shorten_existing_cooldown(repos):
    sender = SafeBotSender(None, repos)
    await sender._note_floodwait(errors.FloodWait(120))
    original = sender.floodwait_until
    await sender._note_floodwait(errors.FloodWait(2))
    assert sender.floodwait_until == original
    assert (sender.floodwait_until - utcnow()).total_seconds() > 110
    assert await repos.floodwaits.remaining('bot', 'bot') > 110
