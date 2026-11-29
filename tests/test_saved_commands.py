from __future__ import annotations

import asyncio
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from pyrogram import enums, errors

from tgtransfer.bot.saved_commands import SavedTransferCommands, parse_message_link, source_message_from_input
from tgtransfer.bot.progress import ProgressSink
from tgtransfer.bot.saved_progress import SavedProgressSink, TransferProgressRouter, compact_card
from tgtransfer.bot.state import ConversationManager, ConversationState
from tgtransfer.telegram.gateway import PermanentError, SourceAccessError
from tgtransfer.telegram.pyrogram_gateway import PyrogramGateway
from tgtransfer.transfer.engine import TransferEngine
from tgtransfer.transfer.models import (
    ChatInfo,
    MediaKind,
    RunRecord,
    RunStatus,
    SkippedItem,
    final_report,
    snapshot_from_run,
)
from tests.conftest import FakeGateway, FakeProvider, FakeSink, make_config, message, run_engine, wait_for
from tests.test_progress import FakeSender, snapshot

SOURCE = -1000000000001
OTHER = -1000000000002
SAVED = 4242


class SourceGateway(FakeGateway):
    def __init__(self):
        super().__init__([message(i, kind=MediaKind.VIDEO, file_size=4) for i in (1, 2, 3)])
        for item in self.messages.values():
            item.chat_id = SOURCE
        self.joined = {SOURCE, OTHER}
        self.member_checks = []
        self.destination_checks = []
        self.blocked_destinations = set()

    async def resolve_chat(self, reference):
        if reference in ('me', SAVED):
            return ChatInfo(SAVED, 'Saved Messages', chat_type='private')
        if reference in ('source', SOURCE):
            return ChatInfo(SOURCE, 'Source', username='source')
        if reference in ('other', OTHER):
            return ChatInfo(OTHER, 'Other', username='other')
        raise SourceAccessError('Source cannot be accessed')

    async def ensure_destination_sendable(self, chat_id):
        self.destination_checks.append(chat_id)
        if chat_id in self.blocked_destinations:
            raise PermanentError('Your linked account cannot upload to this destination.')

    async def ensure_source_member(self, chat_id):
        self.member_checks.append(chat_id)
        if chat_id not in self.joined:
            raise SourceAccessError('Your linked account is not a member of this source.')

    async def get_message(self, chat_id, message_id):
        item = self.messages.get(message_id)
        return replace(item, chat_id=chat_id) if item else None


async def build_commands(settings, repos):
    account_id = await repos.accounts.add(7, '+15551234567', 'encrypted-test', 'Personal', telegram_user_id=SAVED)
    await repos.users.set_active_account(7, account_id)
    gateway = SourceGateway()
    sender = FakeSender()
    standard = FakeSink()
    compact = SavedProgressSink(sender, repos, interval=0.01)
    router = TransferProgressRouter(standard, compact)
    engine = TransferEngine(settings, repos, FakeProvider(gateway), router)
    compact.engine = engine
    conversations = ConversationManager()
    service = SavedTransferCommands(settings, repos, FakeProvider(gateway), engine, sender, conversations)
    return service, gateway, sender, conversations, engine, compact, standard


async def choose_destination(service, state, choice, *, user_id=7, chat_id=7, card_id=None):
    await service.callback(user_id, chat_id,
        SimpleNamespace(message=SimpleNamespace(id=card_id or state.card_message_id)),
        ['saved', 'destination', choice])
    if state.awaiting == 'batch_transfer_options':
        await continue_transfer_options(service, state)


async def continue_transfer_options(service, state, *, user_id=7, chat_id=7):
    await service.callback(
        user_id,
        chat_id,
        SimpleNamespace(message=SimpleNamespace(id=state.card_message_id)),
        ['saved', 'continue'],
    )


async def enter_batch_destination(service, state, destination):
    await service.handle_batch_input(7, 7, SimpleNamespace(text=str(destination)))
    if state.awaiting == 'batch_transfer_options':
        await continue_transfer_options(service, state)


async def start_dw(service, user_id=7, chat_id=7, link='https://t.me/source/1'):
    await service.download_link(user_id, chat_id, [link])
    state = service.conversations.get(user_id)
    if state:
        await continue_transfer_options(service, state, user_id=user_id, chat_id=chat_id)


@pytest.mark.parametrize('link, reference, msg_id', [
    ('https://t.me/source/123', 'source', 123),
    ('t.me/source/5?single', 'source', 5),
    ('(https://t.me/source/8)', 'source', 8),
    ('https://t.me/c/1/123', SOURCE, 123),
    ('https://t.me/c/1/10/123', SOURCE, 123),
    ('https://t.me/source/10/123', 'source', 123),
    ('https://t.me/s/source/123', 'source', 123),
])
def test_saved_message_link_parser(link, reference, msg_id):
    parsed = parse_message_link(link)
    assert parsed.reference == reference
    assert parsed.message_id == msg_id


@pytest.mark.parametrize('link', ['', '123', '@source', 'https://example.com/source/1',
    'https://t.me/source', 'https://t.me/source/no', 'https://t.me/c/1',
    'https://t.me/source/0', 'https://evil@t.me/source/1', 'https://t.me:123/source/1'])
def test_saved_commands_reject_invalid_message_links(link):
    with pytest.raises(ValueError):
        parse_message_link(link)


def test_hidden_forward_never_uses_the_private_bot_message_id():
    hidden = SimpleNamespace(id=999, forward_origin=SimpleNamespace(sender_user=SimpleNamespace(id=1)), text=None)
    with pytest.raises(ValueError, match='hides its source'):
        source_message_from_input(hidden)
    forwarded = SimpleNamespace(id=999, forward_origin=SimpleNamespace(chat=SimpleNamespace(id=SOURCE), message_id=2))
    assert source_message_from_input(forwarded).message_id == 2


@pytest.mark.asyncio
async def test_dw_downloads_only_requested_message_to_linked_accounts_saved_messages(settings, repos):
    service, gateway, sender, conversations, engine, compact, standard = await build_commands(settings, repos)
    await start_dw(service, link='https://t.me/source/2')
    run = (await repos.runs.list_user(7))[0]
    runtime = await run_engine(engine, run.run_id)
    await runtime.task
    assert run.workflow == 'dw'
    assert [dest.chat_id for dest in run.config.destinations] == [SAVED]
    assert gateway.download_calls == [2]
    assert gateway.upload_calls == [2]
    assert gateway.copy_calls == [] and gateway.forward_calls == []
    assert gateway.member_checks == [SOURCE, SOURCE]
    assert conversations.get(7) is None
    assert len(sender.sent) == 1
    assert 'Choose caption and thumbnail settings' in sender.sent[0][1]
    assert any('Trying to download' in edit[2] for edit in sender.edits)
    assert 'File successfully uploaded!' in sender.edits[-1][2]
    assert all(edit[1] == run.progress_message_id for edit in sender.edits)
    assert not standard.updates and not standard.finals
    assert (await repos.runs.get(run.run_id)).progress_message_id == sender.next_id
    await engine.shutdown()
    await compact.shutdown()


@pytest.mark.asyncio
async def test_batch_replaces_setup_prompts_then_edits_one_transfer_card(settings, repos):
    service, gateway, sender, conversations, engine, compact, standard = await build_commands(settings, repos)
    await service.begin_batch(7, 7)
    state = conversations.get(7)
    assert state.awaiting == 'batch_destination_choice'
    assert [button.text for button in sender.sent[-1][2].inline_keyboard[0]] == ['Yes', 'No']
    await choose_destination(service, state, 'no')
    assert state.name == 'saved_batch' and state.awaiting == 'batch_start'
    start_prompt_id = state.card_message_id
    await service.handle_batch_input(7, 7, SimpleNamespace(text='https://t.me/source/1'))
    assert state.awaiting == 'batch_end'
    end_prompt_id = state.card_message_id
    assert end_prompt_id != start_prompt_id
    assert 'end message link' in sender.sent[-1][1]
    assert sender.deleted == [(7, start_prompt_id)]
    await service.handle_batch_input(7, 7, SimpleNamespace(text='https://t.me/c/1/3'))
    assert conversations.get(7) is None
    run = (await repos.runs.list_user(7))[0]
    card_id = run.progress_message_id
    assert card_id not in {start_prompt_id, end_prompt_id}
    assert 'Trying to download' in sender.sent[-1][1]
    assert sender.deleted == [(7, start_prompt_id), (7, end_prompt_id)]
    runtime = await run_engine(engine, run.run_id)
    await runtime.task
    assert run.workflow == 'batch'
    assert (run.config.start_id, run.config.end_id, run.config.count) == (1, 3, None)
    assert [dest.chat_id for dest in run.config.destinations] == [SAVED]
    assert gateway.download_calls == [1, 2, 3]
    assert gateway.upload_calls == [1, 2, 3]
    assert len(sender.sent) == 3
    assert all(edit[1] == card_id for edit in sender.edits if edit[1] != start_prompt_id)
    assert 'Batch Processing Completed!' in sender.edits[-1][2]
    assert 'Successfully processed <b>3</b> messages.' in sender.edits[-1][2]
    assert not standard.updates and not standard.finals
    await engine.shutdown()
    await compact.shutdown()


@pytest.mark.asyncio
async def test_batch_rejects_other_source_and_reversed_end_then_allows_retry(settings, repos):
    service, _, sender, conversations, engine, compact, _ = await build_commands(settings, repos)
    await service.begin_batch(7, 7)
    await choose_destination(service, conversations.get(7), 'no')
    await service.handle_batch_input(7, 7, SimpleNamespace(text='https://t.me/source/2'))
    await service.handle_batch_input(7, 7, SimpleNamespace(text='https://t.me/other/3'))
    assert 'same source' in sender.edits[-1][2]
    assert conversations.get(7).awaiting == 'batch_end'
    assert not await repos.runs.list_user(7)
    await service.handle_batch_input(7, 7, SimpleNamespace(text='https://t.me/source/1'))
    assert 'at or after' in sender.edits[-1][2]
    assert not await repos.runs.list_user(7)
    await service.handle_batch_input(7, 7, SimpleNamespace(text='https://t.me/source/3'))
    run = (await repos.runs.list_user(7))[0]
    await (await run_engine(engine, run.run_id)).task
    await engine.shutdown()
    await compact.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize('workflow', ['batch', 'dw'])
async def test_non_members_get_error_and_no_transfer_is_started(settings, repos, workflow):
    service, gateway, sender, conversations, engine, compact, _ = await build_commands(settings, repos)
    gateway.joined.clear()
    if workflow == 'batch':
        await service.begin_batch(7, 7)
        await choose_destination(service, conversations.get(7), 'no')
        await service.handle_batch_input(7, 7, SimpleNamespace(text='https://t.me/source/1'))
        assert conversations.get(7).awaiting == 'batch_start'
    else:
        await start_dw(service)
    assert 'not a member' in sender.edits[-1][2]
    assert not await repos.runs.list_user(7)
    assert gateway.download_calls == []
    await engine.shutdown()
    await compact.shutdown()


@pytest.mark.asyncio
async def test_deleted_message_is_rejected_before_start(settings, repos):
    service, _, sender, _, engine, compact, _ = await build_commands(settings, repos)
    await start_dw(service, link='https://t.me/source/999')
    assert 'deleted' in sender.edits[-1][2]
    assert not await repos.runs.list_user(7)
    await engine.shutdown()
    await compact.shutdown()


def test_compact_upload_replaces_download_section_and_terminal_removes_both():
    item = replace(snapshot(7, 'run', 1), workflow='dw', item_status='downloading message 1',
        download_current=50, download_total=100)
    assert 'Downloading' in compact_card(item)[1]
    uploading = compact_card(replace(item, item_status='uploading', upload_current=10, upload_total=100))[1]
    assert 'Uploading' in uploading and 'Downloading' not in uploading
    assert '10.00%' in uploading
    finished = compact_card(replace(item, status=RunStatus.COMPLETED, completed=1))[1]
    assert 'File successfully uploaded!' in finished
    assert 'Downloading' not in finished and 'Uploading' not in finished


@pytest.mark.asyncio
async def test_regular_progress_still_uses_standard_sink(repos):
    sender = FakeSender()
    standard = FakeSink()
    compact = SavedProgressSink(sender, repos)
    router = TransferProgressRouter(standard, compact)
    item = snapshot(7, 'regular', 1)
    await router.update(item)
    await router.final(item, 'regular report')
    assert standard.updates == [item]
    assert standard.finals == [(item, 'regular report')]
    assert not sender.sent and not sender.edits
    await compact.shutdown()


@pytest.mark.asyncio
async def test_batch_and_dw_failure_links_are_sent_after_compact_final_card(repos):
    sender = FakeSender()
    standard = ProgressSink(sender, repos)
    compact = SavedProgressSink(sender, repos)
    router = TransferProgressRouter(standard, compact)
    failed = SkippedItem(
        message_id=42,
        link="https://t.me/source/42",
        reason="Failed: upload unavailable",
        destination="Destination",
    )
    item = replace(
        snapshot(7, "failed-batch", 1, RunStatus.COMPLETED),
        workflow="batch",
        failed=1,
        skipped_items=[failed],
    )

    await router.final(item, final_report(item))

    assert any("Failed messages (1)" in text for _, text, _ in sender.sent)
    assert any("https://t.me/source/42" in text for _, text, _ in sender.sent)
    await standard.shutdown()
    await compact.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize('status, is_member, allowed', [
    (enums.ChatMemberStatus.OWNER, None, True),
    (enums.ChatMemberStatus.ADMINISTRATOR, None, True),
    (enums.ChatMemberStatus.MEMBER, None, True),
    (enums.ChatMemberStatus.RESTRICTED, True, True),
    (enums.ChatMemberStatus.RESTRICTED, False, False),
    (enums.ChatMemberStatus.LEFT, None, False),
    (enums.ChatMemberStatus.BANNED, None, False),
])
async def test_real_gateway_requires_membership_even_for_public_sources(settings, status, is_member, allowed):
    client = SimpleNamespace(get_chat_member=AsyncMock(return_value=SimpleNamespace(status=status, is_member=is_member)))
    gateway = PyrogramGateway(client, 'acc', settings)
    if allowed:
        await gateway.ensure_source_member(SOURCE)
    else:
        with pytest.raises(SourceAccessError, match='not a member'):
            await gateway.ensure_source_member(SOURCE)
    client.get_chat_member.assert_awaited_once_with(SOURCE, 'me')


@pytest.mark.asyncio
async def test_membership_rpc_error_becomes_clear_user_error(settings):
    client = SimpleNamespace(get_chat_member=AsyncMock(side_effect=errors.UserNotParticipant()))
    with pytest.raises(SourceAccessError, match='not a member'):
        await PyrogramGateway(client, 'acc', settings).ensure_source_member(SOURCE)

@pytest.mark.asyncio
async def test_membership_is_checked_again_when_run_executes(settings, repos):
    service, gateway, sender, _, engine, compact, _ = await build_commands(settings, repos)
    await start_dw(service)
    gateway.joined.clear()
    run = (await repos.runs.list_user(7))[0]
    runtime = await run_engine(engine, run.run_id)
    await runtime.task
    assert runtime.run.status is RunStatus.FAILED
    assert gateway.download_calls == []
    assert 'not a member' in sender.edits[-1][2]
    await engine.shutdown()
    await compact.shutdown()


@pytest.mark.asyncio
async def test_batch_accepts_identifiable_forwarded_endpoints(settings, repos):
    service, gateway, _, conversations, engine, compact, _ = await build_commands(settings, repos)
    await service.begin_batch(7, 7)
    await choose_destination(service, conversations.get(7), 'no')
    for number in (1, 3):
        forwarded = SimpleNamespace(id=999, text=None, forward_origin=SimpleNamespace(
            chat=SimpleNamespace(id=SOURCE), message_id=number))
        await service.handle_batch_input(7, 7, forwarded)
    assert conversations.get(7) is None
    run = (await repos.runs.list_user(7))[0]
    await (await run_engine(engine, run.run_id)).task
    assert gateway.download_calls == [1, 2, 3]
    await engine.shutdown()
    await compact.shutdown()


@pytest.mark.asyncio
async def test_batch_does_not_replace_regular_wizard(settings, repos):
    service, _, sender, conversations, engine, compact, _ = await build_commands(settings, repos)
    state = ConversationState('wizard', data={'step': 'review'}, card_message_id=500)
    conversations.set(7, state)
    await service.begin_batch(7, 7)
    assert conversations.get(7) is state
    assert 'current setup' in sender.sent[-1][1]
    assert not await repos.runs.list_user(7)
    await engine.shutdown()
    await compact.shutdown()


@pytest.mark.asyncio
async def test_no_account_shows_actionable_error(settings, repos):
    sender = FakeSender()
    service = SavedTransferCommands(settings, repos, None, None, sender, ConversationManager())
    await service.download_link(7, 7, ['https://t.me/source/1'])
    assert '/accounts' in sender.sent[-1][1]
    await service.begin_batch(7, 7)
    assert '/accounts' in sender.sent[-1][1]


@pytest.mark.asyncio
@pytest.mark.parametrize('owner, workflow, should_stop', [(7, 'dw', True), (7, 'batch', True), (8, 'dw', False), (7, 'transfer', False)])
async def test_compact_stop_only_controls_owners_saved_run(owner, workflow, should_stop):
    runtime = SimpleNamespace(user_id=owner, run=SimpleNamespace(run_id='run', workflow=workflow))
    engine = SimpleNamespace(get_runtime=lambda _: runtime, stop=AsyncMock())
    service = SavedTransferCommands(None, None, None, engine, FakeSender(), ConversationManager())
    await service.callback(7, 7, SimpleNamespace(), ['saved', 'stop', 'run'])
    assert engine.stop.await_count == int(should_stop)


@pytest.mark.asyncio
async def test_compact_final_retries_failed_edit_and_ignores_late_progress(repos):
    class IntermittentSender(FakeSender):
        unavailable = True
        async def send_message(self, *args, **kwargs):
            return None if self.unavailable else await super().send_message(*args, **kwargs)
        async def edit_message_text(self, *args, **kwargs):
            return False if self.unavailable else await super().edit_message_text(*args, **kwargs)
    sender = IntermittentSender()
    sink = SavedProgressSink(sender, repos, interval=0.01)
    active = replace(snapshot(7, 'quick', 1), workflow='dw', progress_message_id=101,
        item_status='downloading message 1', download_current=1, download_total=100)
    await sink.update(active)
    finished = replace(active, status=RunStatus.COMPLETED, completed=1)
    await sink.final(finished, 'unused regular report')
    await sink.update(active)
    sender.unavailable = False
    await wait_for(lambda: bool(sender.edits), timeout=2)
    assert 'File successfully uploaded!' in sender.edits[-1][2]
    assert sender.edits[-1][1] == 101
    assert sender.edits[-1][3] is None
    assert not sender.sent
    await sink.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize('workflow, destination_id, destination_name', [('dw', SAVED, 'Saved Messages'), ('batch', OTHER, 'Other')])
async def test_recovery_restores_compact_card_and_selected_destination(settings, repos, workflow, destination_id, destination_name):
    _, gateway, sender, _, engine, compact, standard = await build_commands(settings, repos)
    account = (await repos.accounts.list(7))[0]
    config = make_config(mode='download_upload', start_id=1, end_id=1)
    config.account_id = account['account_id']
    config.source = ChatInfo(SOURCE, 'Source')
    from tgtransfer.transfer.models import Destination
    config.destinations = [Destination(destination_id, destination_name)]
    run = RunRecord('recovered-saved', 7, config, status=RunStatus.RUNNING,
        workflow=workflow, progress_message_id=555, report_chat_id=7)
    await repos.runs.create(run)
    assert await engine.recover() == [run.run_id]
    runtime = await run_engine(engine, run.run_id)
    await runtime.task
    assert runtime.run.workflow == workflow
    assert gateway.upload_calls == [1]
    assert gateway.sent and all(chat_id == destination_id for chat_id, _ in gateway.sent)
    assert all(edit[1] == 555 for edit in sender.edits)
    assert ('File successfully uploaded!' if workflow == 'dw' else 'Batch Processing Completed!') in sender.edits[-1][2]
    assert destination_name in sender.edits[-1][2]
    assert not standard.updates and not standard.finals
    await engine.shutdown()
    await compact.shutdown()


def test_new_run_metadata_roundtrips_and_legacy_runs_keep_standard_card():
    record = RunRecord('quick', 7, make_config(count=1), workflow='batch', progress_message_id=123)
    restored = RunRecord.from_db(record.to_db())
    assert restored.workflow == 'batch' and restored.progress_message_id == 123
    assert snapshot_from_run(restored).workflow == 'batch'
    legacy = record.to_db()
    legacy.pop('workflow')
    legacy.pop('progress_message_id')
    assert RunRecord.from_db(legacy).workflow == 'transfer'

@pytest.mark.asyncio
async def test_two_dw_commands_have_independent_cards_and_destinations(settings, repos):
    service, gateway, sender, _, engine, compact, standard = await build_commands(settings, repos)
    await start_dw(service, link='https://t.me/source/1')
    first_run = (await repos.runs.list_user(7))[0]
    await (await run_engine(engine, first_run.run_id)).task
    await start_dw(service, link='https://t.me/source/2')
    runs = await repos.runs.list_user(7)
    assert len(runs) == 2
    await asyncio.gather(*(engine.get_runtime(run.run_id).task for run in runs))
    records = [await repos.runs.get(run.run_id) for run in runs]
    assert len({record.progress_message_id for record in records}) == 2
    assert len(sender.sent) == 2
    assert sorted(gateway.upload_calls) == [1, 2]
    for record in records:
        assert record.config.destinations[0].chat_id == SAVED
        edits = [text for _, message_id, text, _ in sender.edits if message_id == record.progress_message_id]
        assert 'File successfully uploaded!' in edits[-1]
    assert not standard.updates and not standard.finals
    await engine.shutdown()
    await compact.shutdown()


@pytest.mark.asyncio
async def test_compact_replacement_id_is_retried_until_persisted(settings, repos):
    config = make_config(count=1)
    run = RunRecord('replacement', 7, config, workflow='dw', progress_message_id=500)
    await repos.runs.create(run)
    sender = FakeSender()
    sender.edit_message_text = AsyncMock(side_effect=[False, True, True])
    sink = SavedProgressSink(sender, repos, interval=0.01)
    sink.engine = SimpleNamespace(get_runtime=lambda _: SimpleNamespace(run=run))
    real_update = repos.runs.update
    attempts = 0
    async def interrupted_update(*args, **kwargs):
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise ConnectionError('temporary database failure')
        return await real_update(*args, **kwargs)
    repos.runs.update = interrupted_update
    await sink.update(replace(snapshot_from_run(run), item_status='downloading', download_total=100))
    await wait_for(lambda: not sink._cards[run.run_id].needs_persist, timeout=2)
    stored = await repos.runs.get(run.run_id)
    assert stored.progress_message_id == sender.next_id == run.progress_message_id
    assert len(sender.sent) == 1
    assert attempts >= 2
    await sink.shutdown()


@pytest.mark.asyncio
async def test_batch_accounts_for_missing_middle_messages(settings, repos):
    service, gateway, sender, conversations, engine, compact, _ = await build_commands(settings, repos)
    gateway.messages.pop(2)
    await service.begin_batch(7, 7)
    await choose_destination(service, conversations.get(7), 'no')
    for number in (1, 3):
        await service.handle_batch_input(7, 7, SimpleNamespace(text=f'https://t.me/source/{number}'))
    run = (await repos.runs.list_user(7))[0]
    runtime = await run_engine(engine, run.run_id)
    await runtime.task
    assert runtime.run.counters_with_defaults()['filtered'] == 1
    assert 'Messages: 3 / 3' in sender.edits[-1][2]
    assert 'Unavailable/filtered: 1' in sender.edits[-1][2]
    assert gateway.download_calls == [1, 3]
    await engine.shutdown()
    await compact.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize('args', [[], ['https://t.me/source/1', 'extra']])
async def test_dw_requires_one_link(settings, repos, args):
    sender = FakeSender()
    service = SavedTransferCommands(settings, repos, None, None, sender, ConversationManager())
    await service.download_link(7, 7, args)
    assert sender.sent[0][1].startswith('Usage: /dw')
    assert not await repos.runs.list_user(7)

@pytest.mark.asyncio
async def test_repeated_dw_requests_are_not_suppressed_by_normal_deduplication(settings, repos):
    service, gateway, _, _, engine, compact, _ = await build_commands(settings, repos)
    await repos.dedup.add(7, SOURCE, 1, SAVED)
    for _ in range(2):
        await start_dw(service)
        run = (await repos.runs.list_user(7))[0]
        runtime = await run_engine(engine, run.run_id)
        await runtime.task
        assert runtime.run.counters_with_defaults()['completed'] == 1
    assert gateway.upload_calls == [1, 1]
    await engine.shutdown()
    await compact.shutdown()


@pytest.mark.asyncio
async def test_router_closes_compact_sink_even_when_standard_cleanup_fails():
    standard = SimpleNamespace(shutdown=AsyncMock(side_effect=RuntimeError('cleanup failed')))
    saved = SimpleNamespace(shutdown=AsyncMock())
    with pytest.raises(RuntimeError, match='cleanup failed'):
        await TransferProgressRouter(standard, saved).shutdown()
    saved.shutdown.assert_awaited_once()


@pytest.mark.asyncio
async def test_batch_yes_asks_numeric_destination_before_start_and_uploads_only_there(settings, repos):
    service, gateway, sender, conversations, engine, compact, _ = await build_commands(settings, repos)
    await service.begin_batch(7, 7)
    state = conversations.get(7)
    card_id = state.card_message_id
    await choose_destination(service, state, 'yes')
    assert state.awaiting == 'batch_destination_id'
    assert 'numeric destination ID' in sender.edits[-1][2]
    assert not await repos.runs.list_user(7)
    await enter_batch_destination(service, state, OTHER)
    assert state.awaiting == 'batch_start'
    assert 'Other' in sender.edits[-1][2]
    for number in (1, 3):
        await service.handle_batch_input(7, 7, SimpleNamespace(text=f'https://t.me/source/{number}'))
    run = (await repos.runs.list_user(7))[0]
    await (await run_engine(engine, run.run_id)).task
    assert [destination.chat_id for destination in run.config.destinations] == [OTHER]
    assert all(chat_id == OTHER for chat_id, _ in gateway.sent)
    assert gateway.upload_calls == [1, 2, 3]
    assert gateway.destination_checks == [OTHER, OTHER]
    assert conversations.get(7) is None
    assert len(sender.sent) == 3
    assert sender.deleted[0] == (7, card_id)
    assert all(edit[1] in {card_id, run.progress_message_id} for edit in sender.edits)
    assert 'Destination: <b>Other</b>' in sender.edits[-1][2]
    assert 'Saved Messages' not in sender.edits[-1][2]
    assert 'Successfully processed <b>3</b> messages.' in sender.edits[-1][2]
    assert '/batch' in sender.edits[-1][2]
    await engine.shutdown()
    await compact.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize('step', ['batch_start', 'batch_end'])
async def test_batch_keeps_previous_prompt_and_step_when_new_message_cannot_be_sent(settings, repos, step):
    service, _, sender, conversations, engine, compact, _ = await build_commands(settings, repos)
    await service.begin_batch(7, 7)
    state = conversations.get(7)
    await choose_destination(service, state, 'no')
    if step == 'batch_end':
        await service.handle_batch_input(7, 7, SimpleNamespace(text='https://t.me/source/1'))
    previous_id = state.card_message_id
    previous_deletions = list(sender.deleted)
    previous_edits = list(sender.edits)
    original_send = sender.send_message
    sender.send_message = AsyncMock(return_value=None)
    value = 'https://t.me/source/1' if step == 'batch_start' else 'https://t.me/source/3'
    try:
        await service.handle_batch_input(7, 7, SimpleNamespace(text=value))
        assert state.awaiting == step and state.card_message_id == previous_id
        assert sender.deleted == previous_deletions and sender.edits == previous_edits
        assert not await repos.runs.list_user(7)
        if step == 'batch_start':
            assert 'source' not in state.data and 'start_id' not in state.data
        sender.send_message = original_send
        await service.handle_batch_input(7, 7, SimpleNamespace(text=value))
        assert sender.deleted[-1] == (7, previous_id)
        if step == 'batch_start':
            assert state.awaiting == 'batch_end' and state.card_message_id != previous_id
        else:
            run = (await repos.runs.list_user(7))[0]
            await (await run_engine(engine, run.run_id)).task
            assert run.progress_message_id != previous_id
            assert conversations.get(7) is None
    finally:
        await engine.shutdown()
        await compact.shutdown()


@pytest.mark.asyncio
async def test_batch_cancel_button_tracks_new_end_prompt(settings, repos):
    service, _, sender, conversations, engine, compact, _ = await build_commands(settings, repos)
    await service.begin_batch(7, 7)
    state = conversations.get(7)
    await choose_destination(service, state, 'no')
    start_prompt_id = state.card_message_id
    await service.handle_batch_input(7, 7, SimpleNamespace(text='https://t.me/source/1'))
    end_prompt_id = state.card_message_id
    try:
        await service.callback(7, 7, SimpleNamespace(message=SimpleNamespace(id=start_prompt_id)), ['saved', 'cancel'])
        assert conversations.get(7) is state and state.awaiting == 'batch_end'
        await service.callback(7, 7, SimpleNamespace(message=SimpleNamespace(id=end_prompt_id)), ['saved', 'cancel'])
        assert conversations.get(7) is None
        assert sender.edits[-1][1] == end_prompt_id
        assert 'cancelled' in sender.edits[-1][2]
        assert not await repos.runs.list_user(7)
    finally:
        await engine.shutdown()
        await compact.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize('value', ['@other', 'https://t.me/other', 'not an id', '0', '1.5', '-100' * 20])
async def test_batch_invalid_destination_keeps_prompt_and_allows_retry(settings, repos, value):
    service, _, sender, conversations, engine, compact, _ = await build_commands(settings, repos)
    await service.begin_batch(7, 7)
    state = conversations.get(7)
    await choose_destination(service, state, 'yes')
    await service.handle_batch_input(7, 7, SimpleNamespace(text=value))
    assert state.awaiting == 'batch_destination_id'
    assert 'numeric destination ID' in sender.edits[-1][2]
    assert not await repos.runs.list_user(7)
    await enter_batch_destination(service, state, OTHER)
    assert state.awaiting == 'batch_start'
    await engine.shutdown()
    await compact.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize('inaccessible', [True, False])
async def test_batch_destination_must_be_accessible_and_allow_uploads(settings, repos, inaccessible):
    service, gateway, sender, conversations, engine, compact, _ = await build_commands(settings, repos)
    await service.begin_batch(7, 7)
    state = conversations.get(7)
    await choose_destination(service, state, 'yes')
    value = '-1000000000999' if inaccessible else str(OTHER)
    gateway.blocked_destinations.add(OTHER)
    await service.handle_batch_input(7, 7, SimpleNamespace(text=value))
    assert state.awaiting == 'batch_destination_id'
    assert 'Cannot transfer' in sender.edits[-1][2]
    assert not await repos.runs.list_user(7)
    assert not gateway.download_calls
    gateway.blocked_destinations.clear()
    await enter_batch_destination(service, state, OTHER)
    assert state.awaiting == 'batch_start'
    await engine.shutdown()
    await compact.shutdown()


@pytest.mark.asyncio
async def test_batch_rejects_source_matching_custom_destination(settings, repos):
    service, _, sender, conversations, engine, compact, _ = await build_commands(settings, repos)
    await service.begin_batch(7, 7)
    state = conversations.get(7)
    await choose_destination(service, state, 'yes')
    await enter_batch_destination(service, state, SOURCE)
    await service.handle_batch_input(7, 7, SimpleNamespace(text='https://t.me/source/1'))
    assert 'Source and destination cannot be the same' in sender.edits[-1][2]
    assert state.awaiting == 'batch_start'
    assert not await repos.runs.list_user(7)
    await engine.shutdown()
    await compact.shutdown()


@pytest.mark.asyncio
async def test_batch_destination_buttons_reject_other_users_stale_cards_and_late_clicks(settings, repos):
    service, _, sender, conversations, engine, compact, _ = await build_commands(settings, repos)
    await service.begin_batch(7, 7)
    state = conversations.get(7)
    await choose_destination(service, state, 'yes', user_id=8)
    await choose_destination(service, state, 'yes', card_id=999)
    await choose_destination(service, state, 'yes', chat_id=8)
    assert state.awaiting == 'batch_destination_choice' and not sender.edits
    await service.handle_batch_input(7, 7, SimpleNamespace(text='https://t.me/source/1'))
    assert state.awaiting == 'batch_destination_choice'
    await choose_destination(service, state, 'no')
    assert state.awaiting == 'batch_start'
    await choose_destination(service, state, 'yes')
    assert state.awaiting == 'batch_start' and state.data['destination']['chat_id'] == SAVED
    await engine.shutdown()
    await compact.shutdown()


@pytest.mark.asyncio
async def test_batch_does_not_advance_when_destination_prompt_cannot_be_delivered(settings, repos):
    service, _, sender, conversations, engine, compact, _ = await build_commands(settings, repos)
    await service.begin_batch(7, 7)
    state = conversations.get(7)
    original_edit, original_send = sender.edit_message_text, sender.send_message
    sender.edit_message_text = AsyncMock(return_value=False)
    sender.send_message = AsyncMock(return_value=None)
    await choose_destination(service, state, 'yes')
    assert state.awaiting == 'batch_destination_choice'
    assert 'destination' not in state.data
    sender.edit_message_text, sender.send_message = original_edit, original_send
    await choose_destination(service, state, 'yes')
    sender.edit_message_text = AsyncMock(return_value=False)
    sender.send_message = AsyncMock(return_value=None)
    await service.handle_batch_input(7, 7, SimpleNamespace(text=str(OTHER)))
    assert state.awaiting == 'batch_destination_id'
    assert 'destination' not in state.data
    assert not await repos.runs.list_user(7)
    await engine.shutdown()
    await compact.shutdown()


def test_reference_compact_card_filename_source_link_speed_eta_and_final():
    item = replace(snapshot(7, 'reference', 1), workflow='dw', destinations=['Saved Messages'],
        current_file_name='movie_<test>.mp4', current_link='https://t.me/source/1?x="&y=1',
        item_status='Downloading', download_current=9 * 1024**2, download_total=100 * 1024**2,
        download_speed_bps=1024**2, download_elapsed_seconds=9)
    stage, text = compact_card(item)
    assert stage == 'downloading'
    assert '<b>Filename:</b> <code>movie_&lt;test&gt;.mp4</code>' in text
    assert 'href="https://t.me/source/1?x=&quot;&amp;y=1"' in text
    assert 'Downloading Started…' in text
    assert '9.0 MB / 100.0 MB' in text and '9.00%' in text
    assert '1.0 MB/s' in text and '9s elapsed' in text and '1m 31s remaining' in text
    assert '╭────(Progress Bar)──➢' in text
    final = compact_card(replace(item, status=RunStatus.COMPLETED, completed=1))[1]
    assert final == '<b>✓ File successfully uploaded!</b>\n\n▣ You can find it in your <b>Saved Messages</b> folder.'


@pytest.mark.asyncio
async def test_reference_progress_edits_same_message_through_all_stages(repos):
    sender = FakeSender()
    sink = SavedProgressSink(sender, repos, interval=0.01)
    item = replace(snapshot(7, 'stages', 1), workflow='dw', progress_message_id=321,
        destinations=['Saved Messages'], item_status='Trying to download')
    await sink.update(item)
    await sink.update(replace(item, item_status='downloading', download_current=20, download_total=100))
    await sink.update(replace(item, item_status='uploading', upload_current=10, upload_total=100))
    await sink.final(replace(item, status=RunStatus.COMPLETED, completed=1), '')
    assert not sender.sent and not sender.deleted
    assert [edit[1] for edit in sender.edits] == [321] * 4
    assert 'Trying to download' in sender.edits[0][2]
    assert 'Downloading Started' in sender.edits[1][2]
    keyboard = sender.edits[1][3].inline_keyboard
    assert [[button.text for button in row] for row in keyboard] == [['Refresh', 'Stop']]
    assert [button.callback_data for button in keyboard[0]] == ['saved:refresh:stages', 'saved:stop:stages']
    assert 'Uploading Started' in sender.edits[2][2] and 'Downloading' not in sender.edits[2][2]
    assert 'File successfully uploaded!' in sender.edits[3][2]
    assert sender.edits[-1][3] is None
    await sink.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize('workflow', ['batch', 'dw'])
async def test_compact_refresh_immediately_updates_same_card_and_keeps_terminal_result(repos, workflow):
    sender = FakeSender()
    sink = SavedProgressSink(sender, repos, interval=60)
    router = TransferProgressRouter(FakeSink(), sink)
    active = replace(snapshot(7, 'refreshing', 1), workflow=workflow, progress_message_id=321,
        item_status='downloading', download_current=10, download_total=100)
    await router.update(active)
    latest = replace(active, download_current=40)
    await router.update(latest)
    assert len(sender.edits) == 1
    await router.refresh(latest)
    assert len(sender.edits) == 2 and '40.00%' in sender.edits[-1][2]
    assert all(edit[1] == 321 for edit in sender.edits) and not sender.sent
    await router.final(replace(latest, status=RunStatus.COMPLETED, completed=1), '')
    terminal = sender.edits[-1][2]
    await router.refresh(latest)
    assert sender.edits[-1][2] == terminal and sender.edits[-1][3] is None
    await sink.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize('owner, workflow, chat_id, card_id, allowed', [
    (7, 'batch', 7, 321, True),
    (7, 'dw', 7, 321, True),
    (8, 'dw', 7, 321, False),
    (7, 'transfer', 7, 321, False),
    (7, 'dw', 8, 321, False),
    (7, 'dw', 7, 999, False),
])
async def test_compact_refresh_only_updates_owners_matching_card(owner, workflow, chat_id, card_id, allowed):
    item = replace(snapshot(owner, 'refreshing', 1), workflow=workflow)
    runtime = SimpleNamespace(user_id=owner, run=SimpleNamespace(workflow=workflow,
        report_chat_id=7, progress_message_id=321))
    progress = SimpleNamespace(refresh=AsyncMock())
    engine = SimpleNamespace(get_runtime=lambda _: runtime, snapshot=lambda _: item, progress=progress)
    service = SavedTransferCommands(None, None, None, engine, FakeSender(), ConversationManager())
    await service.callback(7, chat_id, SimpleNamespace(message=SimpleNamespace(id=card_id)),
        ['saved', 'refresh', 'refreshing'])
    assert progress.refresh.await_count == int(allowed)
    if allowed:
        progress.refresh.assert_awaited_once_with(item)


@pytest.mark.asyncio
@pytest.mark.parametrize('chat_type, status, post, permissions, is_member, allowed', [
    ('private', None, False, None, None, True),
    ('bot', None, False, None, None, False),
    ('channel', 'owner', False, None, None, True),
    ('channel', 'administrator', True, None, None, True),
    ('channel', 'administrator', False, None, None, False),
    ('channel', 'member', False, None, None, False),
    ('supergroup', 'administrator', False, False, None, True),
    ('supergroup', 'member', False, True, None, True),
    ('supergroup', 'member', False, False, None, False),
    ('supergroup', 'restricted', False, True, True, True),
    ('supergroup', 'restricted', False, False, True, False),
    ('supergroup', 'restricted', False, True, False, False),
    ('group', 'left', False, True, None, False),
])
async def test_real_gateway_checks_destination_posting_and_media_permissions(
    settings, chat_type, status, post, permissions, is_member, allowed,
):
    member = SimpleNamespace(status=status, privileges=SimpleNamespace(can_post_messages=post),
        is_member=is_member, permissions=SimpleNamespace(can_send_media_messages=permissions))
    client = SimpleNamespace(get_chat=AsyncMock(return_value=SimpleNamespace(type=chat_type, permissions=None)),
        get_chat_member=AsyncMock(return_value=member))
    gateway = PyrogramGateway(client, 'acc', settings)
    if allowed:
        await gateway.ensure_destination_sendable(OTHER)
    else:
        with pytest.raises(PermanentError):
            await gateway.ensure_destination_sendable(OTHER)


@pytest.mark.asyncio
@pytest.mark.parametrize('workflow', ['batch', 'dw'])
@pytest.mark.parametrize('mode, expected', [
    ('keep', 'Original caption'),
    ('append', 'Original caption\n\n<b>My custom caption</b>'),
    ('replace', '<b>My custom caption</b>'),
    ('remove', None),
])
async def test_quick_commands_apply_saved_caption_mode_to_actual_upload(settings, repos, workflow, mode, expected):
    service, gateway, _, conversations, engine, compact, _ = await build_commands(settings, repos)
    gateway.messages[1].caption = 'Original caption'
    gateway.upload_media = AsyncMock(wraps=gateway.upload_media)
    await repos.settings.save(7, {'quick_caption_mode': mode, 'custom_caption': '<b>My custom caption</b>'})
    if workflow == 'dw':
        await start_dw(service)
    else:
        await service.begin_batch(7, 7)
        await choose_destination(service, conversations.get(7), 'yes')
        await enter_batch_destination(service, conversations.get(7), OTHER)
        for _ in range(2):
            await service.handle_batch_input(7, 7, SimpleNamespace(text='https://t.me/source/1'))
    run = (await repos.runs.list_user(7))[0]
    # Later changes must not alter a queued/running command's caption choices.
    await repos.settings.save(7, {'quick_caption_mode': 'remove', 'custom_caption': None})
    runtime = await run_engine(engine, run.run_id)
    await runtime.task
    assert runtime.run.status is RunStatus.COMPLETED and runtime.run.counters_with_defaults()['completed'] == 1
    gateway.upload_media.assert_awaited_once()
    caption = gateway.upload_media.await_args.args[3]
    assert caption.text == expected
    assert caption.parse_mode == ('html' if mode in {'append', 'replace'} else None)
    stored = await repos.runs.get(run.run_id)
    assert stored.config.options.caption.to_dict() == run.config.options.caption.to_dict()
    assert stored.config.options.preserve_thumbnail and stored.config.options.generate_thumbnail
    assert [dest.chat_id for dest in stored.config.destinations] == ([SAVED] if workflow == 'dw' else [OTHER])
    await engine.shutdown()
    await compact.shutdown()


@pytest.mark.asyncio
async def test_dw_default_keeps_original_caption_even_when_custom_caption_is_saved(settings, repos):
    service, gateway, _, _, engine, compact, _ = await build_commands(settings, repos)
    gateway.messages[1].caption = 'Original caption'
    gateway.upload_media = AsyncMock(wraps=gateway.upload_media)
    await repos.settings.save(7, {'custom_caption': '<b>Not enabled for quick commands</b>'})
    await start_dw(service)
    run = (await repos.runs.list_user(7))[0]
    await (await run_engine(engine, run.run_id)).task
    assert gateway.upload_media.await_args.args[3].text == 'Original caption'
    assert run.config.options.caption.custom_caption is None
    await engine.shutdown()
    await compact.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize('workflow', ['batch', 'dw'])
async def test_quick_commands_offer_per_transfer_caption_and_thumbnail_choices(
    settings, repos, workflow
):
    service, _, _, conversations, engine, compact, _ = await build_commands(settings, repos)
    await repos.settings.save(7, {
        'quick_caption_mode': 'keep',
        'quick_thumbnail_mode': 'preserve',
    })
    if workflow == 'dw':
        await service.download_link(7, 7, ['https://t.me/source/1'])
    else:
        await service.begin_batch(7, 7)
        state = conversations.get(7)
        await service.callback(
            7, 7, SimpleNamespace(message=SimpleNamespace(id=state.card_message_id)),
            ['saved', 'destination', 'no'],
        )
    state = conversations.get(7)
    assert state.awaiting in {'dw_transfer_options', 'batch_transfer_options'}
    controls = [
        button.callback_data
        for row in service._options_keyboard(state.data['transfer_options']).inline_keyboard
        for button in row
    ]
    assert 'saved:option:caption:original' in controls
    assert 'saved:option:caption:custom' in controls
    assert 'saved:option:thumbnail:best_frame' in controls

    await service.callback(
        7, 7, SimpleNamespace(message=SimpleNamespace(id=state.card_message_id)),
        ['saved', 'option', 'caption', 'original'],
    )
    await service.callback(
        7, 7, SimpleNamespace(message=SimpleNamespace(id=state.card_message_id)),
        ['saved', 'option', 'thumbnail', 'best_frame'],
    )
    await continue_transfer_options(service, state)
    if workflow == 'batch':
        await service.handle_batch_input(7, 7, SimpleNamespace(text='https://t.me/source/1'))
        await service.handle_batch_input(7, 7, SimpleNamespace(text='https://t.me/source/1'))
    run = (await repos.runs.list_user(7))[0]
    assert run.config.options.caption.preserve_source is False
    assert run.config.options.selected_thumbnail_mode == 'best_frame'
    saved_settings = await repos.settings.get(7)
    assert saved_settings['quick_caption_mode'] == 'keep'
    assert saved_settings['quick_thumbnail_mode'] == 'preserve'
    await (await run_engine(engine, run.run_id)).task
    await engine.shutdown()
    await compact.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize('custom', [None, 'x' * 1025])
async def test_quick_command_rejects_missing_or_invalid_custom_before_download(settings, repos, custom):
    service, gateway, sender, _, engine, compact, _ = await build_commands(settings, repos)
    await repos.settings.save(7, {'quick_caption_mode': 'replace', 'custom_caption': custom})
    await service.download_link(7, 7, ['https://t.me/source/1'])
    await continue_transfer_options(service, service.conversations.get(7))
    assert not await repos.runs.list_user(7)
    assert not gateway.download_calls and not gateway.upload_calls
    assert '/settings' in sender.edits[-1][2]
    await engine.shutdown()
    await compact.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize('workflow', ['batch', 'dw'])
@pytest.mark.parametrize('preserve, generate, source, expected', [
    (True, True, 'cover', b'cover'),
    (True, True, 'missing', b'first-frame'),
    (True, False, 'missing', b'first-frame'),
    (False, True, 'cover', b'first-frame'),
    (False, False, 'cover', None),
    (True, False, 'thumbnail', b'thumbnail'),
])
async def test_quick_thumbnail_preferences_control_actual_upload_and_are_frozen(
    settings, repos, workflow, preserve, generate, source, expected,
):
    service, gateway, _, conversations, engine, compact, _ = await build_commands(settings, repos)
    await repos.settings.save(7, {'quick_preserve_thumbnail': preserve, 'quick_generate_thumbnail': generate})
    async def cover(_message, path):
        if source == 'cover':
            Path(path).write_bytes(b'cover')
            return path
    async def thumbnail(_message, path):
        if source == 'thumbnail':
            Path(path).write_bytes(b'thumbnail')
            return path
    async def first_frame(_video_path, path):
        Path(path).write_bytes(b'first-frame')
        return path
    gateway.download_cover = AsyncMock(side_effect=cover)
    gateway.download_thumbnail = AsyncMock(side_effect=thumbnail)
    gateway.generate_thumbnail = AsyncMock(side_effect=first_frame)
    uploaded_thumbnails = []
    original_upload = gateway.upload_media
    async def upload(*args, **kwargs):
        thumb_path = kwargs.get('thumb_path')
        uploaded_thumbnails.append(Path(thumb_path).read_bytes() if thumb_path else None)
        return await original_upload(*args, **kwargs)
    gateway.upload_media = upload
    if workflow == 'dw':
        await start_dw(service)
    else:
        await service.begin_batch(7, 7)
        await choose_destination(service, conversations.get(7), 'no')
        for _ in range(2):
            await service.handle_batch_input(7, 7, SimpleNamespace(text='https://t.me/source/1'))
    run = (await repos.runs.list_user(7))[0]
    await repos.settings.save(7, {'quick_preserve_thumbnail': not preserve, 'quick_generate_thumbnail': not generate})
    runtime = await run_engine(engine, run.run_id)
    await runtime.task
    assert runtime.run.status is RunStatus.COMPLETED and runtime.run.counters_with_defaults()['completed'] == 1
    assert uploaded_thumbnails == [expected]
    assert gateway.download_cover.await_count == int(preserve)
    assert gateway.download_thumbnail.await_count == int(preserve and source != 'cover')
    assert gateway.generate_thumbnail.await_count == int(
        (generate and not preserve) or (preserve and source == 'missing')
    )
    restored = await repos.runs.get(run.run_id)
    expected_mode = "preserve" if preserve else "first_frame" if generate else "none"
    assert restored.config.options.selected_thumbnail_mode == expected_mode
    assert restored.config.options.caption.preserve_source is True
    await engine.shutdown()
    await compact.shutdown()
