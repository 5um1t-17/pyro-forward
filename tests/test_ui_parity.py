from types import SimpleNamespace
from unittest.mock import AsyncMock
import pytest
from tests.test_bot_navigation import create_ui
from tests.conftest import make_config
from tgtransfer.crypto import SessionCipher

@pytest.mark.asyncio
async def test_reference_download_wizard_saves_review_edits(settings,repos):
    handlers,wizard,sender,conversations=create_ui(settings,repos)
    cipher=SessionCipher(SessionCipher.generate_key())
    account=await repos.accounts.add(1,'+15551234567',cipher.encrypt('session'),'Main')
    await repos.users.set_active_account(1,account)
    await wizard.start_new(1,1)
    state=conversations.get(1)
    assert state.data['step']=='source_type'
    await wizard.handle_callback(1,1,'cb','wiz:source_type:any')
    assert state.awaiting=='source_manual'
    await wizard.handle_text(1,1,'https://t.me/testchannel')
    assert state.data['step']=='source_confirm'
    await wizard.handle_callback(1,1,'cb','wiz:source_ok')
    await wizard.handle_callback(1,1,'cb','wiz:dest_manual')
    await wizard.handle_text(1,1,'-2002')
    await wizard.handle_callback(1,1,'cb','wiz:next')
    assert state.data['step']=='dest_confirm'
    await wizard.handle_callback(1,1,'cb','wiz:dest_ok')
    await wizard.handle_callback(1,1,'cb','wiz:range_preset:50')
    assert state.data['step']=='setup' and state.data['count']==50
    await wizard.handle_callback(1,1,'cb','wiz:setup_done')
    await wizard.handle_callback(1,1,'cb','wiz:sched_now')
    await wizard.handle_callback(1,1,'cb','wiz:edit_menu')
    keyboard=sender.messages[-1][2]
    assert all('mode' not in b.callback_data for row in keyboard.inline_keyboard for b in row)
    await wizard.handle_callback(1,1,'cb','wiz:edit:title')
    await wizard.handle_text(1,1,'My downloads')
    await wizard.handle_callback(1,1,'cb','wiz:edit:delay')
    await wizard.handle_text(1,1,'0.5')
    await wizard.handle_callback(1,1,'cb','wiz:save')
    doc=(await repos.jobs.list(1))[0]['config']
    assert doc['title']=='My downloads' and doc['delay_seconds']==0.5
    assert doc['mode']=='download_upload' and doc['count']==50

@pytest.mark.asyncio
@pytest.mark.parametrize('original_id',[None,7])
async def test_range_forward_requires_original_source_message_id(settings,repos,original_id):
    _,wizard,sender,conversations=create_ui(settings,repos)
    await wizard.start_new(1,1,config=make_config(mode='download_upload',count=1))
    state=conversations.get(1)
    await wizard.handle_callback(1,1,'cb','wiz:range_custom')
    message=SimpleNamespace(id=900,forward_from_chat=SimpleNamespace(id=state.data['source']['chat_id']),forward_from_message_id=original_id)
    assert await wizard.handle_forwarded(1,1,message)
    if original_id is None:
        assert state.awaiting=='range_start' and state.data.get('start_id') is None
    else:
        assert state.data['start_id']==7 and state.awaiting=='range_end'

@pytest.mark.asyncio
async def test_hidden_forward_cannot_pick_bot_chat_id(settings,repos):
    _,wizard,sender,conversations=create_ui(settings,repos)
    await wizard.start_new(1,1,config=make_config(mode='download_upload',count=1))
    state=conversations.get(1)
    await wizard.handle_callback(1,1,'cb','wiz:range_custom')
    message=SimpleNamespace(id=900,forward_sender_name='Hidden')
    assert await wizard.handle_forwarded(1,1,message)
    assert state.awaiting=='range_start' and state.data.get('start_id') is None

@pytest.mark.asyncio
async def test_schedule_back_returns_to_setup(settings,repos):
    _,wizard,sender,conversations=create_ui(settings,repos)
    await wizard.start_new(1,1,config=make_config(mode='download_upload',count=1))
    state=conversations.get(1)
    await wizard.handle_callback(1,1,'cb','wiz:setup_done')
    await wizard.handle_callback(1,1,'cb','wiz:back')
    assert state.data['step']=='setup'

@pytest.mark.asyncio
async def test_invalid_edit_delay_keeps_previous_value(settings,repos):
    _,wizard,sender,conversations=create_ui(settings,repos)
    await wizard.start_new(1,1,config=make_config(mode='download_upload',count=1,delay=2))
    state=conversations.get(1)
    await wizard.handle_callback(1,1,'cb','wiz:edit:delay')
    await wizard.handle_text(1,1,'nan')
    assert state.data['delay']==2 and state.awaiting=='edit_delay'

@pytest.mark.parametrize('value,valid',[
    ('<b>'+('x'*1024)+'</b>',True),
    ('&amp;'*1024,True),
    ('😀'*512,True),
    ('😀'*513,False),
    ('<a href="https://example.com">'+('x'*1025)+'</a>',False),
])
def test_caption_limit_counts_formatted_text(value,valid):
    from tgtransfer.transfer.captions import valid_caption_length
    assert valid_caption_length(value) is valid

@pytest.mark.asyncio
async def test_final_report_saves_owned_transfer_as_named_job(settings,repos):
    from tgtransfer.transfer.models import RunRecord, RunStatus
    handlers,wizard,sender,conversations=create_ui(settings,repos)
    run=RunRecord(run_id='finished',user_id=1,config=make_config(mode='download_upload',count=1),status=RunStatus.COMPLETED)
    await repos.runs.create(run)
    callback=SimpleNamespace(id='cb',message=SimpleNamespace(id=800,chat=SimpleNamespace(id=1)),from_user=SimpleNamespace(id=1),data='report:save:finished')
    await handlers.on_callback(None,callback)
    assert conversations.get(1).awaiting=='edit_title'
    await wizard.handle_text(1,1,'Reusable download')
    assert (await repos.jobs.list(1))[0]['config']['title']=='Reusable download'
    callback.from_user.id=2
    await handlers.on_callback(None,callback)
    assert conversations.get(2) is None

@pytest.mark.asyncio
async def test_continue_uses_unfinished_range_and_retains_download_engine(settings,repos):
    from tgtransfer.transfer.models import RunRecord, RunStatus
    handlers,_,sender,_=create_ui(settings,repos)
    handlers.engine=SimpleNamespace(start=AsyncMock(return_value='child'))
    run=RunRecord(run_id='stopped',user_id=1,config=make_config(mode='download_upload',count=None,start_id=1,end_id=10),status=RunStatus.CANCELLED,resolved_start_id=1,resolved_end_id=10,last_committed_id=4)
    await repos.runs.create(run)
    callback=SimpleNamespace(id='cb',message=None)
    await handlers._callback(1,1,callback,'report:continue:stopped')
    config=handlers.engine.start.await_args.args[0]
    assert config.start_id==5 and config.end_id==10 and config.count is None
    assert config.mode.value=='download_upload'
    assert run.config.start_id==1
    await handlers._callback(1,1,callback,'report:continue:stopped')
    handlers.engine.start.assert_awaited_once()
