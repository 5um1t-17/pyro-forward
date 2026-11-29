from types import SimpleNamespace
from unittest.mock import AsyncMock
import asyncio
import pytest
from tgtransfer.bot.media_echo import MediaEcho
from tgtransfer.bot.retry_reports import ReportRetries
from tgtransfer.transfer.engine import TransferEngine
from tgtransfer.transfer.models import RunRecord, RunStatus, MediaKind, TransferConfig
from tests.conftest import FakeGateway, FakeProvider, FakeSink, make_config, message, run_engine


def attachment(mid,group=None):
    return SimpleNamespace(id=mid,media_group_id=group,photo=SimpleNamespace(file_id=f"file-{mid}"),caption=f"caption-{mid}",caption_entities=None)


@pytest.mark.asyncio
async def test_media_echo_preserves_album_order_and_caption(settings,repos):
    await repos.settings.save(1,{'custom_caption':'<b>Saved</b>'})
    sender=SimpleNamespace(send_media=AsyncMock(return_value=[SimpleNamespace(id=80),SimpleNamespace(id=81)]),delete_message=AsyncMock(return_value=True))
    echo=MediaEcho(sender,repos)
    try:
        await echo.send(1,1,[attachment(2,'g'),attachment(1,'g')])
        media=sender.send_media.await_args.kwargs['media']
        assert [item.media for item in media]==['file-1','file-2']
        assert media[0].caption=='caption-1\n\n<b>Saved</b>'
        assert media[1].caption=='caption-2'
        assert len(echo.deletions)==2
    finally:await echo.shutdown()


@pytest.mark.asyncio
async def test_failed_echo_never_deletes_original(repos):
    await repos.settings.save(1,{'custom_caption':'Saved'})
    sender=SimpleNamespace(send_media=AsyncMock(return_value=None),delete_message=AsyncMock())
    echo=MediaEcho(sender,repos)
    await echo.send(1,1,[attachment(1)])
    assert not echo.deletions
    sender.delete_message.assert_not_awaited()
    await echo.shutdown()


@pytest.mark.asyncio
async def test_echo_without_saved_caption_does_not_resend(repos):
    sender=SimpleNamespace(send_media=AsyncMock())
    echo=MediaEcho(sender,repos)
    await echo.send(1,1,[attachment(1)])
    sender.send_media.assert_not_awaited()
    await echo.shutdown()


@pytest.mark.asyncio
async def test_echo_overflow_sends_saved_caption_separately(repos):
    await repos.settings.save(1,{'custom_caption':'Saved'})
    sender=SimpleNamespace(send_media=AsyncMock(return_value=SimpleNamespace(id=80)),send_message=AsyncMock(return_value=SimpleNamespace(id=81)),delete_message=AsyncMock(return_value=True))
    echo=MediaEcho(sender,repos)
    item=attachment(1);item.caption='x'*1024
    try:
        await echo.send(1,1,[item])
        assert sender.send_media.await_args.kwargs['caption']=='x'*1024
        sender.send_message.assert_awaited_once_with(1,'Saved')
    finally:await echo.shutdown()


@pytest.mark.asyncio
async def test_deletion_retries_failed_ids_only(repos):
    sender=SimpleNamespace(delete_message=AsyncMock(side_effect=[False,True,True]))
    echo=MediaEcho(sender,repos,sleep=AsyncMock())
    await echo._delete_later(1,[10,11],60)
    assert [call.args[1] for call in sender.delete_message.await_args_list]==[10,11,10]


@pytest.mark.asyncio
async def test_sparse_retry_downloads_only_selected_ids_in_order(settings,repos):
    class RecordedGateway(FakeGateway):
        def __init__(self):
            super().__init__([message(mid,kind=MediaKind.PHOTO,file_size=1) for mid in (1,2,3,1000000)])
            self.requested=[]
        async def get_messages(self,chat_id,ids):
            self.requested.extend(ids)
            return await super().get_messages(chat_id,ids)
    gateway=RecordedGateway()
    engine=TransferEngine(settings,repos,FakeProvider(gateway),FakeSink())
    config=make_config(mode='download_upload',count=None,start_id=1,end_id=1000000)
    config.selected_message_ids=[1000000,1,3,1]
    restored=TransferConfig.from_dict(config.to_dict())
    run_id=await engine.start(restored,1)
    runtime=await run_engine(engine,run_id)
    assert runtime.run.status is RunStatus.COMPLETED
    assert gateway.requested==[1,3,1000000]
    assert gateway.download_calls==[1,3,1000000]
    assert gateway.upload_calls==[1,3,1000000]
    assert engine.snapshot(runtime).total==3
    await engine.shutdown()


@pytest.mark.asyncio
async def test_retry_report_validates_ownership_and_excludes_duplicates(repos):
    config=make_config(mode='download_upload',count=10)
    run=RunRecord(run_id='old',user_id=1,config=config,status=RunStatus.COMPLETED,skipped_items=[
        {'message_id':2,'link':'https://t.me/source/2','reason':'Failed: timeout'},
        {'message_id':4,'link':'https://t.me/source/4','reason':'Failed: Connection lost'},
        {'message_id':5,'link':'https://t.me/source/5','reason':'Already transferred earlier; duplicate protection'},
    ])
    await repos.runs.create(run)
    engine=SimpleNamespace(start=AsyncMock(return_value='child'))
    sender=SimpleNamespace(send_message=AsyncMock(),answer_callback=AsyncMock())
    retry=ReportRetries(repos,engine,sender)
    callback=SimpleNamespace(id='cb',message=None)
    await retry.handle(2,2,callback,['retry','auto','old'])
    engine.start.assert_not_awaited()
    await retry.handle(1,1,callback,['retry','auto','old'])
    queued=engine.start.await_args.args[0]
    assert queued.selected_message_ids==[2,4] and queued.mode.value=='download_upload'
    assert config.count==10 and config.selected_message_ids is None
    await retry.handle(1,1,callback,['retry','auto','old'])
    engine.start.assert_awaited_once()


@pytest.mark.asyncio
async def test_report_selection_cannot_inject_unknown_id(repos):
    run=RunRecord(run_id='old',user_id=1,config=make_config(mode='download_upload',count=10),status=RunStatus.COMPLETED,skipped_items=[{'message_id':2,'link':'https://t.me/source/2','reason':'Skipped by user'}])
    await repos.runs.create(run)
    engine=SimpleNamespace(start=AsyncMock(return_value='child'))
    sender=SimpleNamespace(send_message=AsyncMock(),edit_message_text=AsyncMock(return_value=True),answer_callback=AsyncMock())
    retry=ReportRetries(repos,engine,sender)
    callback=SimpleNamespace(id='cb',message=SimpleNamespace(id=80))
    await retry.handle(1,1,callback,['retry','toggle','old','0','999'])
    assert retry.selections[(1,'old')]==set()
    await retry.handle(1,1,callback,['retry','toggle','old','0','2'])
    await retry.handle(1,1,callback,['retry','run','old'])
    assert engine.start.await_args.args[0].selected_message_ids==[2]
