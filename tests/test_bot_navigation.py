from __future__ import annotations

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from tgtransfer.bot.handlers import BotHandlers
from tgtransfer.bot import format as fmt
from tgtransfer.bot.icons import button
from tgtransfer.bot.keyboards import accounts_keyboard, admin_keyboard, main_menu
from tgtransfer.bot.state import ConversationManager, ConversationState
from tgtransfer.bot.wizard import Wizard
from tests.conftest import FakeGateway, make_config
from tests.test_wizard import FakeAccounts, FakeBotSender


class Access:
    async def is_authorized(self, _user):
        return True

    def is_admin(self, _user):
        return False


class UnavailableSender(FakeBotSender):
    async def edit_message_text(self, *args, **kwargs):
        return False

    async def send_message(self, *args, **kwargs):
        return None


def create_ui(settings, repos, sender=None):
    sender = sender or FakeBotSender()
    conversations = ConversationManager()
    accounts = FakeAccounts(FakeGateway())
    wizard = Wizard(settings, repos, Access(), accounts, None, None, sender, conversations)
    handlers = BotHandlers(None, settings, repos, Access(), accounts, None, None,
        sender, conversations, None, wizard, lambda: {})
    return handlers, wizard, sender, conversations


@pytest.mark.asyncio
async def test_wizard_replaces_card_when_moving_between_steps(settings, repos):
    _, wizard, sender, conversations = create_ui(settings, repos)
    await wizard.start_new(1, 1, config=make_config(count=1))
    state = conversations.get(1)
    card = state.card_message_id
    await wizard._back(1, 1, state)
    await wizard._back(1, 1, state)
    assert state.card_message_id != card
    assert len(sender.messages) == 3
    assert sender.deletions == [(1, card), (1, state.card_message_id - 1)]


@pytest.mark.asyncio
async def test_failed_step_render_restores_displayed_input_and_data(settings, repos):
    _, wizard, sender, conversations = create_ui(settings, repos)
    state = ConversationState('wizard', data={'chat_id': 1, 'step': 'source', 'nested': {'value': 1}}, awaiting='source_manual')
    conversations.set(1, state)
    await wizard._render(state, 'Enter source', None)
    card = state.card_message_id
    state.data['step'] = 'dest'
    state.data['nested']['value'] = 2
    state.awaiting = 'dest_manual'
    wizard.sender = UnavailableSender()
    assert await wizard._render(state, 'Enter destination', None) is False
    assert state.data['step'] == 'source'
    assert state.data['nested']['value'] == 1
    assert state.awaiting == 'source_manual'
    assert state.card_message_id == card
    assert wizard.sender.deletions == []


@pytest.mark.asyncio
async def test_main_menu_replaces_and_deletes_setup(settings, repos):
    handlers, wizard, sender, conversations = create_ui(settings, repos)
    await wizard.start_new(1, 1, config=make_config(count=1))
    card = conversations.get(1).card_message_id
    await handlers._main_menu(1, 1)
    assert 'Welcome' in sender.messages[-1][1]
    assert sender.deletions == [(1, card)]
    assert conversations.get(1) is None


@pytest.mark.asyncio
@pytest.mark.parametrize('action', ['main_menu', 'cancel'])
async def test_failed_menu_or_cancel_keeps_current_setup(settings, repos, action):
    handlers, wizard, sender, conversations = create_ui(settings, repos)
    await wizard.start_new(1, 1, config=make_config(count=1))
    state = conversations.get(1)
    handlers.sender = UnavailableSender()
    operation = handlers._main_menu if action == 'main_menu' else handlers._cancel
    await operation(1, 1)
    assert conversations.get(1) is state
    assert handlers._screens[1] == state.card_message_id
    assert handlers.sender.deletions == []


@pytest.mark.asyncio
async def test_setup_completion_replaces_card_and_removes_submit_buttons(settings, repos):
    handlers, wizard, sender, conversations = create_ui(settings, repos)
    await wizard.start_new(1, 1, config=make_config(count=1))
    state = conversations.get(1)
    card = state.card_message_id
    await wizard._save_job(1, 1, state)
    assert conversations.get(1) is None
    assert 'Open jobs' in str(sender.messages[-1][2])
    assert sender.deletions == [(1, card)]
    assert await repos.jobs.count(1) == 1


@pytest.mark.asyncio
async def test_failed_completion_render_retires_submit_buttons(settings, repos):
    handlers, wizard, sender, conversations = create_ui(settings, repos)
    await wizard.start_new(1, 1, config=make_config(count=1))
    state = conversations.get(1)
    wizard.sender = UnavailableSender()
    await wizard._save_job(1, 1, state)
    assert state.name == 'notice'
    assert conversations.get(1) is state
    assert await wizard.handle_callback(1, 1, 'cb', 'wiz:save') is False
    assert await repos.jobs.count(1) == 1
    assert wizard.sender.deletions == []


@pytest.mark.asyncio
@pytest.mark.parametrize('command', ['start', 'status', 'help', 'skip'])
async def test_recovery_commands_work_during_pending_input(settings, repos, command):
    handlers, _, sender, conversations = create_ui(settings, repos)
    conversations.set(1, ConversationState('wizard', awaiting='source_manual'))
    handlers._main_menu = AsyncMock()
    handlers._status = AsyncMock()
    handlers._skip = AsyncMock()
    update = SimpleNamespace(from_user=SimpleNamespace(id=1, first_name='User'),
        chat=SimpleNamespace(id=1), command=[command])
    await handlers.on_command(None, update)
    assert not any('Finish the current step' in text for _, text, _ in sender.messages)
    if command == 'start':
        handlers._main_menu.assert_awaited_once()
    elif command == 'status':
        handlers._status.assert_awaited_once()
    elif command == 'skip':
        handlers._skip.assert_awaited_once()
    else:
        assert sender.messages


@pytest.mark.asyncio
async def test_progress_buttons_do_not_replace_navigation_screen(settings, repos):
    handlers, _, _, _ = create_ui(settings, repos)
    handlers._screens[1] = 500
    handlers._progress_callback = AsyncMock()
    callback = SimpleNamespace(from_user=SimpleNamespace(id=1),
        message=SimpleNamespace(id=900, chat=SimpleNamespace(id=1)), id='cb', data='pg:refresh')
    await handlers.on_callback(None, callback)
    assert handlers._screens[1] == 500


@pytest.mark.asyncio
async def test_fast_callbacks_for_one_user_do_not_overlap(settings, repos):
    handlers, _, _, _ = create_ui(settings, repos)
    active = 0
    maximum = 0
    async def action(*args):
        nonlocal active, maximum
        active += 1
        maximum = max(maximum, active)
        await asyncio.sleep(0.01)
        active -= 1
        return True
    handlers._callback = action
    callback = SimpleNamespace(from_user=SimpleNamespace(id=1),
        message=SimpleNamespace(id=500, chat=SimpleNamespace(id=1)), id='cb', data='noop')
    await asyncio.gather(handlers.on_callback(None, callback), handlers.on_callback(None, callback))
    assert maximum == 1


def test_main_menu_exposes_status_and_admin_tools_only_to_admins():
    user_buttons = [
        button
        for row in main_menu().inline_keyboard
        for button in row
    ]
    admin_buttons = [
        button
        for row in main_menu(is_admin=True).inline_keyboard
        for button in row
    ]
    assert [item.callback_data for item in main_menu().inline_keyboard[0]] == ["wiz:start"]
    assert [item.callback_data for item in main_menu().inline_keyboard[1]] == ["menu:accounts", "menu:jobs"]
    assert [item.callback_data for item in main_menu().inline_keyboard[2]] == ["menu:settings", "menu:stats"]
    assert main_menu().inline_keyboard[3][0].callback_data == "menu:help"
    assert not any(item.callback_data == "menu:status" for item in user_buttons)
    assert not any(item.callback_data == "menu:admin" for item in user_buttons)
    assert any(item.text == "Admin tools" and item.callback_data == "menu:admin" for item in admin_buttons)
    assert {
        row[0].callback_data for row in admin_keyboard().inline_keyboard[1:3]
    } == {
        "menu:authorize", "menu:revoke"
    }
    account_buttons = [item for row in accounts_keyboard([], None, 0, 1).inline_keyboard for item in row]
    assert not any(item.callback_data == "wiz:bot_start" for item in account_buttons)


def test_main_menu_describes_download_only_workflow():
    text = fmt.main_menu_text("A & B")
    assert "Download messages" in text
    assert "Saved Messages or another chat" in text
    assert "New transfer</b> to download messages" in text
    assert "A &amp; B" in text
    assert "Copy Mode" not in text
    assert "Forward Mode" not in text


def test_buttons_remove_decorative_icons_and_keep_callbacks_and_names():
    action = button("↓ New transfer", callback_data="wiz:start")
    dynamic = button("✅ Personal 📌", callback_data="acct:view:account-1")
    assert action.text == "New transfer"
    assert action.callback_data == "wiz:start"
    assert dynamic.text == "Personal 📌"
    assert dynamic.callback_data == "acct:view:account-1"


@pytest.mark.asyncio
async def test_unknown_callback_shows_an_actionable_response(settings, repos):
    handlers, _, sender, _ = create_ui(settings, repos)
    callback = SimpleNamespace(
        from_user=SimpleNamespace(id=1),
        message=SimpleNamespace(id=500, chat=SimpleNamespace(id=1)),
        id="cb",
        data="unknown:action",
    )
    await handlers.on_callback(None, callback)
    assert sender.answers[-1] == (
        "cb",
        "This button is no longer available. Open the menu and try again.",
    )

@pytest.mark.asyncio
async def test_restarting_setup_keeps_previous_state_when_display_fails(settings, repos):
    _, wizard, _, conversations = create_ui(settings, repos)
    await wizard.start_new(1, 1, config=make_config(count=1))
    previous = conversations.get(1)
    wizard.sender = UnavailableSender()
    await wizard.start_new(1, 1)
    assert conversations.get(1) is previous
    assert wizard.sender.deletions == []


@pytest.mark.asyncio
async def test_replacement_card_is_sent_before_old_card_is_deleted(settings, repos):
    order = []
    class ReplacementSender(FakeBotSender):
        async def edit_message_text(self, *args, **kwargs):
            return False
        async def send_message(self, *args, **kwargs):
            order.append('send')
            return await super().send_message(*args, **kwargs)
        async def delete_message(self, *args):
            order.append('delete')
            return await super().delete_message(*args)
    _, wizard, sender, _ = create_ui(settings, repos, ReplacementSender())
    state = ConversationState('wizard', data={'chat_id': 1, 'step': 'source'}, card_message_id=400)
    assert await wizard._render(state, 'Source', None)
    assert order == ['send', 'delete']
    assert state.card_message_id != 400


@pytest.mark.asyncio
async def test_explicit_close_cancels_hidden_input(settings, repos):
    handlers, _, sender, conversations = create_ui(settings, repos)
    conversations.set(1, ConversationState('login', awaiting='login_code'))
    callback = SimpleNamespace(from_user=SimpleNamespace(id=1),
        message=SimpleNamespace(id=500, chat=SimpleNamespace(id=1)), id='cb', data='menu:close')
    await handlers.on_callback(None, callback)
    assert conversations.get(1) is None
    assert sender.deletions == [(1, 500)]


@pytest.mark.asyncio
async def test_stale_setup_buttons_cannot_change_current_setup(settings, repos):
    handlers, wizard, sender, conversations = create_ui(settings, repos)
    await wizard.start_new(1, 1, config=make_config(count=1))
    state = conversations.get(1)
    step = state.data['step']
    callback = SimpleNamespace(from_user=SimpleNamespace(id=1),
        message=SimpleNamespace(id=400, chat=SimpleNamespace(id=1)), id='cb', data='wiz:back')
    await handlers.on_callback(None, callback)
    assert conversations.get(1) is state
    assert state.data['step'] == step
    assert 'no longer active' in sender.answers[-1][1]

@pytest.mark.asyncio
async def test_task_details_never_overwrite_or_delete_progress_card(settings, repos):
    from tgtransfer.bot.progress import ProgressSink
    from tests.test_progress import snapshot
    handlers, _, sender, _ = create_ui(settings, repos)
    progress = ProgressSink(sender, repos, interval=100)
    handlers.progress = progress
    await progress.update(snapshot(1, 'run-a', 1))
    await progress.refresh(1, 1)
    progress_id = progress._cards[1].message_id
    callback = SimpleNamespace(message=SimpleNamespace(id=progress_id))
    await handlers._progress_callback(1, 1, callback, ['pg', 'details', 'run-a', '0'])
    details_id = handlers._detail_screens[1]
    assert details_id != progress_id
    assert not any(edit[1] == progress_id and 'Task details' in edit[2] for edit in sender.edits)
    await handlers._progress_callback(1, 1, SimpleNamespace(message=SimpleNamespace(id=details_id)), ['pg', 'return', 'run-a'])
    assert (1, details_id) in sender.deletions
    assert (1, progress_id) not in sender.deletions
    await handlers._progress_callback(1, 1, callback, ['pg', 'return', 'run-a'])
    assert (1, progress_id) not in sender.deletions
    await progress.shutdown()

@pytest.mark.asyncio
async def test_saved_commands_are_registered_and_dispatched_separately(settings, repos):
    from tgtransfer.bot.handlers import USER_COMMANDS
    handlers, _, sender, conversations = create_ui(settings, repos)
    handlers.saved_commands = SimpleNamespace(begin_batch=AsyncMock(), download_link=AsyncMock())
    for command in (['batch'], ['dw', 'https://t.me/source/1']):
        update = SimpleNamespace(from_user=SimpleNamespace(id=1, first_name='User'),
            chat=SimpleNamespace(id=1), command=command)
        await handlers.on_command(None, update)
    assert 'batch' in USER_COMMANDS and 'dw' in USER_COMMANDS
    handlers.saved_commands.begin_batch.assert_awaited_once_with(1, 1)
    handlers.saved_commands.download_link.assert_awaited_once_with(1, 1, ['https://t.me/source/1'])
    assert conversations.get(1) is None
    assert sender.deletions == []


@pytest.mark.asyncio
async def test_dw_accepts_a_reply_to_a_telegram_link(settings, repos):
    handlers, _, _, _ = create_ui(settings, repos)
    handlers.saved_commands = SimpleNamespace(download_link=AsyncMock())
    update = SimpleNamespace(
        from_user=SimpleNamespace(id=1, first_name='User'),
        chat=SimpleNamespace(id=1), command=['dw'],
        reply_to_message=SimpleNamespace(text='https://t.me/source/123'),
    )

    await handlers.on_command(None, update)

    handlers.saved_commands.download_link.assert_awaited_once_with(1, 1, ['https://t.me/source/123'])


@pytest.mark.asyncio
async def test_a_bare_telegram_link_starts_the_dw_flow(settings, repos):
    handlers, _, _, _ = create_ui(settings, repos)
    handlers.saved_commands = SimpleNamespace(
        handle_batch_input=AsyncMock(return_value=False),
        download_link=AsyncMock(),
    )
    update = SimpleNamespace(
        from_user=SimpleNamespace(id=1, first_name='User'),
        chat=SimpleNamespace(id=1), text='https://t.me/source/123', id=99,
        forward_origin=None,
    )

    await handlers.on_text(None, update)

    handlers.saved_commands.download_link.assert_awaited_once_with(1, 1, ['https://t.me/source/123'])


@pytest.mark.asyncio
async def test_forwarded_command_text_remains_batch_input(settings, repos):
    from pyrogram import enums
    handlers, _, _, _ = create_ui(settings, repos)
    registered = []
    client = SimpleNamespace(add_handler=lambda handler: registered.append(handler), me=SimpleNamespace(username='testbot', usernames=[]))
    handlers.client = client
    handlers.register()
    forwarded = SimpleNamespace(text='/start', caption=None,
        chat=SimpleNamespace(type=enums.ChatType.PRIVATE),
        forward_origin=SimpleNamespace(chat=SimpleNamespace(id=-1001), message_id=5))
    assert not await registered[0].filters(client, forwarded)
    assert await registered[1].filters(client, forwarded)


@pytest.mark.asyncio
async def test_forwarded_post_replies_with_only_the_original_message_link(settings, repos):
    handlers, _, sender, _ = create_ui(settings, repos)
    forwarded = SimpleNamespace(
        from_user=SimpleNamespace(id=1),
        chat=SimpleNamespace(id=1),
        text=None,
        forward_origin=SimpleNamespace(
            chat=SimpleNamespace(id=-1001234567890, username="otherbot"),
            message_id=42,
        ),
    )

    await handlers.on_text(None, forwarded)

    assert sender.messages == [(1, "https://t.me/otherbot/42", None)]


@pytest.mark.asyncio
async def test_forward_from_private_bot_sends_its_profile_link(settings, repos):
    handlers, _, sender, _ = create_ui(settings, repos)
    forwarded = SimpleNamespace(
        from_user=SimpleNamespace(id=1),
        chat=SimpleNamespace(id=1),
        text=None,
        forward_origin=SimpleNamespace(
            sender_user=SimpleNamespace(id=777, is_bot=True, username="otherbot"),
            message_id=None,
        ),
    )

    await handlers.on_text(None, forwarded)

    assert sender.messages == [(1, "https://t.me/otherbot", None)]


@pytest.mark.asyncio
async def test_forwarded_bot_post_sends_profile_and_original_post_links(settings, repos):
    handlers, _, sender, _ = create_ui(settings, repos)
    forwarded = SimpleNamespace(
        from_user=SimpleNamespace(id=1),
        chat=SimpleNamespace(id=1),
        text=None,
        forward_from=SimpleNamespace(id=777, is_bot=True, username="otherbot"),
        forward_from_chat=SimpleNamespace(id=-1001234567890, username="otherchannel"),
        forward_from_message_id=42,
    )

    await handlers.on_text(None, forwarded)

    assert sender.messages == [
        (1, "https://t.me/otherbot\nhttps://t.me/otherchannel/42", None)
    ]


@pytest.mark.asyncio
async def test_settings_offers_quick_settings_with_explicit_thumbnail_modes(settings, repos):
    from tgtransfer.bot.keyboards import settings_keyboard
    handlers, _, sender, _ = create_ui(settings, repos)
    doc = await repos.settings.get(1)
    buttons = [button for row in settings_keyboard(doc, settings).inline_keyboard for button in row]
    assert sum(button.callback_data == 'set:quick_settings' for button in buttons) == 1
    assert not any(button.callback_data in {'set:quick_caption', 'set:quick_thumbnail'} for button in buttons)
    await handlers._settings_callback(1, 1, 'quick_settings')
    text, keyboard = sender.messages[-1][1:3]
    assert '/batch and /dw' in text and 'Keep original caption' in text
    switches = [button for row in keyboard.inline_keyboard for button in row
                if button.callback_data.startswith('set:quick_settings:')]
    assert [button.callback_data for button in switches] == [
        'set:quick_settings:original:0', 'set:quick_settings:custom:1',
        'set:quick_settings:thumbnail:preserve',
        'set:quick_settings:thumbnail:first_frame',
        'set:quick_settings:thumbnail:best_frame',
    ]
    assert [button.text for button in switches[2:]] == [
        '[x] Keep source; random fallback', 'First frame', 'Random sharp frame',
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize('mode', ['preserve', 'first_frame', 'best_frame'])
async def test_quick_thumbnail_mode_is_saved_for_new_commands(settings, repos, mode):
    handlers, _, sender, _ = create_ui(settings, repos)
    await handlers._settings_callback(1, 1, f'quick_settings:thumbnail:{mode}')
    doc = await repos.settings.get(1)
    assert doc['quick_thumbnail_mode'] == mode
    assert doc['quick_preserve_thumbnail'] is (mode == 'preserve')
    assert doc['quick_generate_thumbnail'] is True
    text = sender.messages[-1][1]
    assert 'sharpest of five random frames' in text


@pytest.mark.asyncio
@pytest.mark.parametrize(
    'preserve, generate, expected',
    [(True, True, 'preserve'), (False, True, 'first_frame'), (False, False, 'none')],
)
async def test_legacy_thumbnail_settings_migrate_to_a_single_mode(
    repos, preserve, generate, expected
):
    await repos.settings.save(3, {
        'quick_preserve_thumbnail': preserve,
        'quick_generate_thumbnail': generate,
    })
    assert (await repos.settings.get(3))['quick_thumbnail_mode'] == expected


@pytest.mark.asyncio
@pytest.mark.parametrize('mode', ['keep', 'append', 'replace', 'remove'])
async def test_caption_mode_settings_persist_per_user_and_keep_saved_caption(settings, repos, mode):
    handlers, _, sender, _ = create_ui(settings, repos)
    await repos.settings.save(1, {'custom_caption': '<b>Saved</b>'})
    await handlers._settings_callback(1, 1, f'quick_caption:{mode}')
    doc = await repos.settings.get(1)
    assert doc['quick_caption_mode'] == mode
    assert doc['custom_caption'] == '<b>Saved</b>'
    assert (await repos.settings.get(2))['quick_caption_mode'] == 'keep'
    text = sender.edits[-1][2] if sender.edits else sender.messages[-1][1]
    assert 'Batch / DW settings' in text


@pytest.mark.asyncio
@pytest.mark.parametrize('mode', ['append', 'replace', 'invalid'])
async def test_caption_mode_settings_reject_missing_custom_or_unknown_mode(settings, repos, mode):
    handlers, _, sender, _ = create_ui(settings, repos)
    await handlers._settings_callback(1, 1, f'quick_caption:{mode}')
    assert (await repos.settings.get(1))['quick_caption_mode'] == 'keep'
    assert ('Set a custom caption' if mode != 'invalid' else 'Choose one') in sender.messages[-1][1]


@pytest.mark.asyncio
async def test_settings_offers_thumbnail_mode_choices(settings, repos):
    from tgtransfer.bot.keyboards import settings_keyboard
    handlers, _, sender, _ = create_ui(settings, repos)
    doc = await repos.settings.get(1)
    assert doc['quick_preserve_thumbnail'] is True and doc['quick_generate_thumbnail'] is True
    buttons = [button for row in settings_keyboard(doc, settings).inline_keyboard for button in row]
    assert any(button.callback_data == 'set:quick_settings' for button in buttons)
    await handlers._settings_callback(1, 1, 'quick_thumbnail')
    text, keyboard = sender.messages[-1][1:3]
    assert '/batch and /dw' in text and 'sharpest of five random frames' in text
    buttons = [button for row in keyboard.inline_keyboard for button in row]
    assert any(button.text == '[x] Keep source; random fallback' and button.callback_data == 'set:quick_settings:thumbnail:preserve' for button in buttons)
    assert any(button.text == 'Random sharp frame' and button.callback_data == 'set:quick_settings:thumbnail:best_frame' for button in buttons)


@pytest.mark.asyncio
@pytest.mark.parametrize('toggle, field, other', [
    ('preserve', 'quick_preserve_thumbnail', 'quick_generate_thumbnail'),
    ('first_frame', 'quick_generate_thumbnail', 'quick_preserve_thumbnail'),
])
async def test_quick_thumbnail_switch_persists_independently_per_user(settings, repos, toggle, field, other):
    handlers, _, sender, _ = create_ui(settings, repos)
    await repos.settings.save(1, {'quick_caption_mode': 'replace', 'custom_caption': '<b>Mine</b>'})
    for _ in range(2):
        await handlers._settings_callback(1, 1, f'quick_settings:{toggle}:0')
        doc = await repos.settings.get(1)
        assert doc[field] is False and doc[other] is True
        assert doc['quick_caption_mode'] == 'replace' and doc['custom_caption'] == '<b>Mine</b>'
    other_user = await repos.settings.get(2)
    assert other_user[field] is True and other_user[other] is True
    keyboard = sender.edits[-1][3] if sender.edits else sender.messages[-1][2]
    buttons = [button for row in keyboard.inline_keyboard for button in row]
    assert any(
        button.callback_data == f"set:quick_settings:thumbnail:{doc['quick_thumbnail_mode']}"
        for button in buttons
    )
    await handlers._settings_callback(1, 1, f'quick_settings:{toggle}:1')
    assert (await repos.settings.get(1))[field] is True


@pytest.mark.asyncio
@pytest.mark.parametrize('action', [
    'quick_thumbnail:unknown:0', 'quick_thumbnail:preserve:bad', 'quick_thumbnail:first_frame:0:extra',
    'quick_settings:unknown:0', 'quick_settings:original:bad', 'quick_settings:custom:1:extra',
    'quick_settings:original',
])
async def test_invalid_thumbnail_callback_cannot_change_preferences(settings, repos, action):
    handlers, _, _, _ = create_ui(settings, repos)
    await handlers._settings_callback(1, 1, action)
    doc = await repos.settings.get(1)
    assert doc['quick_preserve_thumbnail'] is True and doc['quick_generate_thumbnail'] is True
    assert doc['quick_caption_mode'] == 'keep'


@pytest.mark.asyncio
@pytest.mark.parametrize('mode, toggle, enabled, expected', [
    ('keep', 'original', False, 'remove'), ('remove', 'original', True, 'keep'),
    ('replace', 'original', True, 'append'), ('append', 'original', False, 'replace'),
    ('keep', 'custom', True, 'append'), ('append', 'custom', False, 'keep'),
    ('remove', 'custom', True, 'replace'), ('replace', 'custom', False, 'remove'),
])
async def test_quick_caption_switches_preserve_other_choices(settings, repos, mode, toggle, enabled, expected):
    from tgtransfer.transfer.captions import quick_caption_options
    handlers, _, sender, _ = create_ui(settings, repos)
    await repos.settings.save(1, {
        'custom_caption': '<b>Saved</b>', 'quick_caption_mode': mode,
        'quick_preserve_thumbnail': False, 'quick_generate_thumbnail': True,
    })
    for _ in range(2):
        await handlers._settings_callback(1, 1, f'quick_settings:{toggle}:{int(enabled)}')
        doc = await repos.settings.get(1)
        assert doc['quick_caption_mode'] == expected
        assert doc['custom_caption'] == '<b>Saved</b>'
        assert doc['quick_preserve_thumbnail'] is False and doc['quick_generate_thumbnail'] is True
    assert (await repos.settings.get(2))['quick_caption_mode'] == 'keep'
    options = quick_caption_options(doc)
    assert options.preserve_source == (expected in {'keep', 'append'})
    assert options.custom_caption == ('<b>Saved</b>' if expected in {'append', 'replace'} else None)
    text, keyboard = sender.messages[-1][1:3]
    assert 'Batch / DW settings' in text
    switches = [button for row in keyboard.inline_keyboard for button in row
                if button.callback_data.startswith('set:quick_settings:')]
    assert len(switches) == 5
    assert any(button.callback_data == f'set:quick_settings:{toggle}:{int(not enabled)}' for button in switches)


@pytest.mark.asyncio
@pytest.mark.parametrize('mode', ['keep', 'remove'])
async def test_saved_caption_switch_requires_saved_text(settings, repos, mode):
    handlers, _, sender, _ = create_ui(settings, repos)
    await repos.settings.save(1, {'quick_caption_mode': mode})
    await handlers._settings_callback(1, 1, 'quick_settings:custom:1')
    assert (await repos.settings.get(1))['quick_caption_mode'] == mode
    assert 'Set a custom caption' in sender.messages[-1][1]
