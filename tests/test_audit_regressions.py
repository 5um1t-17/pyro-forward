from types import SimpleNamespace
from unittest.mock import AsyncMock
import pytest
from tests.test_bot_navigation import create_ui
from tests.conftest import make_config
from tgtransfer.utils import parse_chat_ref
from tgtransfer.scheduler.service import SchedulerService

@pytest.mark.parametrize('link,chat,msg', [
 ('https://t.me/c/1234/15/90', -1000000001234, 90),
 ('https://t.me/c/1234/90', -1000000001234, 90),
 ('https://t.me/public/15/90', 'public', 90),
 ('https://t.me/s/public/90', 'public', 90),
])
def test_topic_and_preview_links(link, chat, msg):
 ref = parse_chat_ref(link)
 assert (ref.value,ref.message_id) == (chat,msg)

@pytest.mark.asyncio
async def test_latest_count_reaches_download_config(settings,repos):
 _,wizard,sender,conversations=create_ui(settings,repos)
 await wizard.start_new(1,1,config=make_config(mode='download_upload',count=1))
 state=conversations.get(1)
 await wizard.handle_callback(1,1,'cb','wiz:range_latest')
 assert state.awaiting=='range_count'
 await wizard.handle_text(1,1,'25')
 config=await wizard._build_config(1,state)
 assert config.count==25 and config.start_id is None and config.end_id is None
 assert config.mode.value=='download_upload'

@pytest.mark.asyncio
async def test_wrong_source_link_keeps_input_open(settings,repos):
 _,wizard,sender,conversations=create_ui(settings,repos)
 await wizard.start_new(1,1,config=make_config(mode='download_upload',count=1))
 state=conversations.get(1)
 await wizard.handle_callback(1,1,'cb','wiz:range_custom')
 await wizard.handle_text(1,1,'https://t.me/c/999999/22')
 assert state.awaiting=='range_start'
 assert not state.data.get('start_id')
 assert 'different chat' in sender.messages[-1][1]

@pytest.mark.asyncio
@pytest.mark.parametrize('value',['nan','inf','-1','3601'])
async def test_invalid_delay_callback_cannot_poison_settings(settings,repos,value):
 handlers,_,sender,_=create_ui(settings,repos)
 await handlers._settings_callback(1,1,'delay:'+value)
 assert (await repos.settings.get(1)).get('default_delay_seconds') is None

@pytest.mark.asyncio
async def test_database_outage_replies_to_message_instead_of_callback(settings,repos):
 handlers,_,sender,_=create_ui(settings,repos)
 from pymongo.errors import AutoReconnect
 handlers.access.is_authorized=AsyncMock(side_effect=AutoReconnect('offline'))
 await handlers.on_text(None,SimpleNamespace(id=13,from_user=SimpleNamespace(id=1),chat=SimpleNamespace(id=1),text='hello'))
 assert sender.messages and not sender.answers

@pytest.mark.asyncio
async def test_bad_schedule_cannot_block_other_jobs(settings,repos):
 bad=make_config(mode='download_upload',count=1)
 from tgtransfer.transfer.models import ScheduleSpec
 bad.schedule=ScheduleSpec(kind='daily',time_utc='broken')
 bad_id=await repos.jobs.save(1,bad)
 good=make_config(mode='download_upload',count=1)
 good.schedule=ScheduleSpec(kind='daily',time_utc='12:00')
 good_id=await repos.jobs.save(1,good)
 scheduler=SchedulerService(settings,repos,None)
 await scheduler.sync_schedules()
 assert (await repos.jobs.get(1,bad_id))['enabled'] is False
 assert (await repos.jobs.get(1,good_id))['next_run_at'] is not None

@pytest.mark.asyncio
async def test_wizard_uses_saved_delay_and_preserves_zero(settings,repos):
 from dataclasses import replace
 settings=replace(settings,default_delay_seconds=2.0)
 await repos.settings.save(1,{'default_delay_seconds':0.0})
 _,wizard,_,conversations=create_ui(settings,repos)
 await wizard.start_new(1,1)
 state=conversations.get(1)
 assert state.data['delay']==0.0
 config=make_config(mode='download_upload',count=1)
 await wizard.start_new(1,1,config=config)
 assert (await wizard._build_config(1,conversations.get(1))).delay_seconds==0.0

@pytest.mark.parametrize('field,value',[('scheduler_interval',0),('chunk_stall_timeout',float('nan')),('default_delay_seconds',float('inf'))])
def test_invalid_timing_settings_fail_at_startup(settings,field,value):
 from dataclasses import replace
 from tgtransfer.config import ConfigError
 with pytest.raises(ConfigError):
  replace(settings,**{field:value}).validate()

@pytest.mark.asyncio
async def test_thumbnail_can_be_disabled_without_disabling_download(settings,repos):
 _,wizard,sender,conversations=create_ui(settings,repos)
 await wizard.start_new(1,1,config=make_config(mode='download_upload',count=1))
 await wizard.handle_callback(1,1,'cb','wiz:thumb:none')
 config=await wizard._build_config(1,conversations.get(1))
 assert config.options.selected_thumbnail_mode=='none'
 assert config.mode.value=='download_upload'

@pytest.mark.asyncio
async def test_failed_settings_navigation_retains_pending_input(settings,repos):
 from tests.test_bot_navigation import UnavailableSender
 from tgtransfer.bot.state import ConversationState
 handlers,_,_,conversations=create_ui(settings,repos)
 state=ConversationState('wizard',awaiting='source_manual')
 conversations.set(1,state)
 handlers.sender=UnavailableSender()
 await handlers._settings(1,1)
 assert conversations.get(1) is state
