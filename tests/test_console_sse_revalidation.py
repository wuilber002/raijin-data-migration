"""An already-open operational SSE must not outlive revoked authorization."""
import asyncio
from datetime import timedelta
from types import SimpleNamespace

import pytest
from sqlalchemy import event, select

from app import main
from test_maintenance_http import http_runtime


def viewer():
    with main.SessionLocal() as session:
        row=session.scalar(select(main.ConsoleSession).where(main.ConsoleSession.token_hash==main.hash_opaque_token('VIEWER')))
        return row.id,row.user_id,row.last_seen_at


async def _inline_thread_call(function,*args,**kwargs):
    # Test only the stream state machine; real executor/network behavior needs
    # the separate browser integration test.
    return function(*args,**kwargs)


@pytest.mark.parametrize('failure',['revoked','disabled','idle','absolute','password','role','missing'])
def test_stream_revalidation_is_read_only_and_rejects_invalid_session(http_runtime,failure):
    session_id,user_id,last_seen=viewer()
    assert main.console_stream_session_valid(session_id,user_id)
    assert not main.console_stream_session_valid(session_id,user_id+1000)
    with main.SessionLocal.begin() as session:
        browser=session.get(main.ConsoleSession,session_id);user=session.get(main.ConsoleUser,user_id)
        if failure=='revoked':browser.revoked_at=main.utcnow()
        elif failure=='disabled':user.enabled=False
        elif failure=='idle':browser.idle_expires_at=main.utcnow()-timedelta(seconds=1)
        elif failure=='absolute':browser.expires_at=main.utcnow()-timedelta(seconds=1)
        elif failure=='password':user.must_change_password=True
        elif failure=='role':user.role='UNKNOWN'
        else:session.delete(browser)
    assert not main.console_stream_session_valid(session_id,user_id)
    if failure!='missing':
        with main.SessionLocal() as session:
            assert session.get(main.ConsoleSession,session_id).last_seen_at==last_seen


def test_open_stream_drops_queued_event_after_revocation(http_runtime,monkeypatch):
    session_id,user_id,_=viewer()
    broadcaster=main.ConsoleChangeBroadcaster()
    monkeypatch.setattr(main,'console_change_broadcaster',broadcaster)
    monkeypatch.setattr(main,'CONSOLE_SSE_AUTH_RECHECK_SECONDS',.02)
    monkeypatch.setattr(main,'CONSOLE_SSE_HEARTBEAT_SECONDS',.01)
    monkeypatch.setattr(asyncio,'to_thread',_inline_thread_call)
    async def exercise():
        class ConnectedRequest:
            state=SimpleNamespace(console_principal={'id':user_id,'role':'VIEWER'},console_session_id=session_id)
            async def is_disconnected(self):return False
        request=ConnectedRequest()
        response=await main.stream_operational_changes(request);stream=response.body_iterator
        try:
            assert (await anext(stream)).startswith('event: ready')
            with main.SessionLocal.begin() as session:
                session.get(main.ConsoleSession,session_id).revoked_at=main.utcnow()
            await asyncio.sleep(.03)
            broadcaster.publish(main.console_change_payload(kind='TASK_UPDATED',source_id=1))
            with pytest.raises(StopAsyncIteration):
                await anext(stream)
        finally:
            await stream.aclose()
    asyncio.run(exercise())
    assert broadcaster.snapshot()['subscribers']==0


def test_stream_revalidation_fails_closed_when_database_is_unavailable(monkeypatch):
    def unavailable():
        raise RuntimeError('database unavailable')
    monkeypatch.setattr(main,'SessionLocal',unavailable)
    assert not main.console_stream_session_valid(1,1)


def test_stream_revalidation_uses_one_read_only_statement(http_runtime):
    engine, _ = http_runtime
    session_id, user_id, _ = viewer()
    statements = []

    def record_statement(_conn, _cursor, statement, _parameters, _context, _many):
        statements.append(statement)

    event.listen(engine, 'before_cursor_execute', record_statement)
    try:
        assert main.console_stream_session_valid(session_id, user_id)
    finally:
        event.remove(engine, 'before_cursor_execute', record_statement)
    assert len(statements) == 1
    assert statements[0].lstrip().upper().startswith('SELECT ')


def test_open_stream_keeps_delivering_after_valid_revalidation(http_runtime,monkeypatch):
    session_id,user_id,_=viewer()
    broadcaster=main.ConsoleChangeBroadcaster()
    monkeypatch.setattr(main,'console_change_broadcaster',broadcaster)
    monkeypatch.setattr(main,'CONSOLE_SSE_AUTH_RECHECK_SECONDS',.02)
    monkeypatch.setattr(asyncio,'to_thread',_inline_thread_call)
    async def exercise():
        class ConnectedRequest:
            state=SimpleNamespace(console_principal={'id':user_id,'role':'VIEWER'},console_session_id=session_id)
            async def is_disconnected(self):return False
        response=await main.stream_operational_changes(ConnectedRequest())
        stream=response.body_iterator
        try:
            assert (await anext(stream)).startswith('event: ready')
            await asyncio.sleep(.03)
            broadcaster.publish(main.console_change_payload(kind='TASK_UPDATED',source_id=1))
            assert (await anext(stream)).startswith('event: change')
        finally:
            await stream.aclose()
    asyncio.run(exercise())
    assert broadcaster.snapshot()['subscribers']==0
