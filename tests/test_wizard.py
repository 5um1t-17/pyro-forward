from __future__ import annotations

from types import SimpleNamespace

import pytest

from tgtransfer.bot.handlers import BotHandlers
from tgtransfer.bot.wizard import Wizard
from tgtransfer.crypto import SessionCipher
from tgtransfer.scheduler.service import SchedulerService
from tgtransfer.transfer.engine import TransferEngine
from tests.conftest import FakeGateway, FakeProvider, make_config


class FakeBotSender:
    def __init__(self):
        self.messages = []
        self.edits = []
        self.deletions = []
        self.answers = []
        self.next_id = 500
        self._latest_text = ""

    async def send_message(
        self, chat_id, text, *, reply_markup=None, disable_web_page_preview=True,
        allow_during_flood=False,
    ):
        from dataclasses import dataclass

        @dataclass
        class M:
            id: int

        self.next_id += 1
        self.messages.append((chat_id, text, reply_markup))
        self._latest_text = text
        return M(self.next_id)

    async def edit_message_text(
        self, chat_id, message_id, text, *, reply_markup=None, allow_during_flood=False
    ):
        self.edits.append((chat_id, message_id, text, reply_markup))
        self._latest_text = text
        return True

    async def delete_message(self, chat_id, message_id):
        self.deletions.append((chat_id, message_id))
        return True

    async def answer_callback(self, callback_id, text=None, *, alert=False):
        self.answers.append((callback_id, text))

    def last_text(self) -> str:
        return self._latest_text


class FakeAccounts:
    def __init__(self, gateway):
        self.gateway = gateway

    async def get_gateway(self, user_id, account_id):
        return self.gateway

    async def cancel_login(self, user_id):
        return None


class FakeConversations:
    from tgtransfer.bot.state import ConversationManager as _CM

    def __init__(self):
        self._manager = self._CM()

    def __getattr__(self, name):
        return getattr(self._manager, name)


@pytest.mark.asyncio
async def test_wizard_builds_config_and_saves_job(settings, repos):
    from tgtransfer.bot.state import ConversationManager

    cipher = SessionCipher(SessionCipher.generate_key())
    account_id = await repos.accounts.add(
        40, "+15551234567", cipher.encrypt("session"), "main", username="tester"
    )
    await repos.users.set_active_account(40, account_id)
    gateway = FakeGateway([])
    engine = TransferEngine(settings, repos, FakeProvider(gateway), None)
    scheduler = SchedulerService(settings, repos, engine)
    sender = FakeBotSender()
    conversations = ConversationManager()
    wizard = Wizard(
        settings,
        repos,
        None,
        FakeAccounts(gateway),
        engine,
        scheduler,
        sender,
        conversations,
    )
    await wizard.start_new(40, 40)
    assert "New transfer" in sender.last_text()
    await wizard.handle_callback(40, 40, "c2", "wiz:source_type:any")
    assert "Step 1" in sender.last_text()
    await wizard.handle_callback(40, 40, "c3", "wiz:src_manual")
    await wizard.handle_text(
        40, 40, "https://t.me/testchannel", message_id=901
    )
    assert "Source set" in sender.last_text()
    await wizard.handle_callback(40, 40, "confirm-source", "wiz:source_ok")
    assert "destination" in sender.last_text().casefold()
    assert (40, 901) in sender.deletions
    await wizard.handle_callback(40, 40, "c4", "wiz:dest_manual")
    await wizard.handle_text(40, 40, "-2002", message_id=902)
    assert (40, 902) in sender.deletions
    await wizard.handle_callback(40, 40, "c5", "wiz:next")
    assert "Destination set" in sender.last_text()
    await wizard.handle_callback(40, 40, "confirm-dest", "wiz:dest_ok")
    await wizard.handle_text(40, 40, "https://t.me/testchannel/1", message_id=903)
    assert "end message link" in sender.last_text()
    await wizard.handle_text(40, 40, "https://t.me/testchannel/2", message_id=904)
    assert "Transfer setup" in sender.last_text()
    assert (40, 903) not in sender.deletions
    assert (40, 904) not in sender.deletions
    await wizard.handle_callback(40, 40, "c7", "wiz:filter:everything")
    await wizard.handle_callback(40, 40, "c8", "wiz:setup_done")
    assert "Schedule" in sender.last_text()
    await wizard.handle_callback(40, 40, "c9", "wiz:sched_now")
    review = sender.last_text()
    assert "Review transfer" in review and "Chat -2002" in review and "messages 1-2" in review
    assert "Download Mode" in review
    await wizard.handle_callback(40, 40, "c10", "wiz:save")
    jobs = await repos.jobs.list(40)
    assert len(jobs) == 1
    config = jobs[0]["config"]
    assert config["source"]["chat_id"] == -1001
    assert [d["chat_id"] for d in config["destinations"]] == [-2002]
    assert config["count"] is None
    assert config["start_id"] == 1 and config["end_id"] == 2
    assert config["mode"] == "download_upload"
    assert sender.deletions
    await scheduler.shutdown()


@pytest.mark.asyncio
async def test_new_transfer_menu_button_starts_wizard(settings, repos):
    class Access:
        async def is_authorized(self, _user_id):
            return True

    class WizardStub:
        def __init__(self, conversations):
            self.started = []
            self.conversations = conversations

        async def start_new(self, user_id, chat_id, *, message_id=None):
            self.started.append((user_id, chat_id))
            self.conversations.set(
                user_id, SimpleNamespace(card_message_id=message_id or 501)
            )

    class Conversations:
        def __init__(self):
            self.states = {}

        def get(self, _user_id):
            return self.states.get(_user_id)

        def set(self, user_id, state):
            self.states[user_id] = state

        def clear(self, _user_id):
            return None

    sender = FakeBotSender()
    conversations = Conversations()
    wizard = WizardStub(conversations)
    handlers = BotHandlers(
        client=None,
        settings=settings,
        repos=repos,
        access=Access(),
        accounts=None,
        engine=None,
        scheduler=None,
        sender=sender,
        conversations=conversations,
        progress=None,
        wizard=wizard,
        health=lambda: {},
    )
    handlers._screens[50] = 700
    callback = SimpleNamespace(
        from_user=SimpleNamespace(id=50, first_name="Tester"),
        message=SimpleNamespace(id=700, chat=SimpleNamespace(id=50)),
        id="cb-1",
        data="wiz:start",
    )

    await handlers.on_callback(None, callback)

    assert wizard.started == [(50, 50)]
    assert sender.deletions == []
    assert sender.answers == [("cb-1", None)]


@pytest.mark.asyncio
async def test_back_preserves_selections_and_plain_text_does_not_reset(settings, repos):
    from tgtransfer.bot.state import ConversationManager

    cipher = SessionCipher(SessionCipher.generate_key())
    account_id = await repos.accounts.add(
        41, "+15551234567", cipher.encrypt("session"), "main", username="tester"
    )
    gateway = FakeGateway([])
    engine = TransferEngine(settings, repos, FakeProvider(gateway), None)
    scheduler = SchedulerService(settings, repos, engine)
    sender = FakeBotSender()
    conversations = ConversationManager()
    wizard = Wizard(
        settings, repos, None, FakeAccounts(gateway), engine, scheduler, sender, conversations
    )
    await wizard.start_new(41, 41, config=make_config(count=2))
    state = conversations.get(41)
    await wizard._render_dest(41, 41, state)
    await wizard.handle_callback(41, 41, "c1", "wiz:next")
    assert state.data["step"] == "dest_confirm"
    await wizard.handle_callback(41, 41, "c2", "wiz:back")
    assert state.data["step"] == "dest"
    assert state.data["destinations"]
    state.data["step"] = "range"
    state.awaiting = "range_count"
    handled = await wizard.handle_text(41, 41, "not a number")
    assert handled is True
    assert conversations.get(41) is not None
    assert conversations.get(41).awaiting == "range_count"
    await scheduler.shutdown()

@pytest.mark.asyncio
async def test_new_wizard_enables_thumbnail_preservation_and_fallback(settings, repos):
    from tgtransfer.bot.state import ConversationManager
    conversations = ConversationManager()
    wizard = Wizard(settings, repos, None, FakeAccounts(FakeGateway()), None, None,
        FakeBotSender(), conversations)
    await wizard.start_new(40, 40)
    assert conversations.get(40).data['options']['preserve_thumbnail'] is True
    assert conversations.get(40).data['options']['generate_thumbnail'] is True
    # Editing a saved job must still respect deliberately disabled options.
    config = make_config(count=1, mode='download_upload', options={
        'preserve_thumbnail': False, 'generate_thumbnail': False})
    await wizard.start_new(40, 40, config=config)
    assert conversations.get(40).data['options']['preserve_thumbnail'] is False
    assert conversations.get(40).data['options']['generate_thumbnail'] is False
