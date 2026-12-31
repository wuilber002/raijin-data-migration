from sqlalchemy import select, text
from sqlalchemy.orm import Session
import pytest

from app import main as m, materialization_guard as guard
from test_controller_source_lock_boundaries import seed, readable
from test_restored_transfer_priority import session


def test_read_releases_fence_and_rechecks_settings(session, monkeypatch):
    if session.bind.dialect.name != 'postgresql':
        pytest.skip('PostgreSQL lock compatibility')
    source, rid = seed(session, 'dynamic')
    settings = m.runtime_settings(session)
    session.commit()
    calls = []

    def history(current, identity, size):
        assert readable(current.bind, identity)
        calls.append('history')
        with Session(current.bind) as editor:
            editor.get(m.DynamicPipelineRun, rid).restore_tier = 'STANDARD'
            editor.commit()
        return {}

    monkeypatch.setattr(m, 'transfer_history_profiles', history)
    def work():
        run = session.get(m.DynamicPipelineRun, rid)
        assert m.wave_configurations.admit_run(session, run)
        assert not readable(session.bind, source)
        with session.bind.begin() as transfer:
            transfer.execute(text("SET LOCAL lock_timeout='300ms'"))
            transfer.execute(select(m.Source.id).where(m.Source.id == source)
                             .with_for_update(read=True, key_share=True))
        calls.append(run.restore_tier)
        guard.inputs(session, run, settings)
        pytest.fail("obsolete forecast accepted")
    assert not guard.run_unit(session, rid, lambda: None, work)
    assert calls == ['BULK', 'history', 'STANDARD']
    assert readable(session.bind, source)


def test_timeout_preserves_previous_commit_and_retries(session, monkeypatch):
    if session.bind.dialect.name != 'postgresql':
        pytest.skip('PostgreSQL SQL timeout')
    _, rid = seed(session, 'dynamic')
    def write(sequence, timeout=False):
        session.get(m.DynamicPipelineRun, rid).next_sequence = sequence
        session.flush()
        if timeout:
            session.execute(text("SET LOCAL statement_timeout='30ms'"))
            session.execute(text('SELECT pg_sleep(1)'))
        return True
    assert guard.run_unit(session, rid, lambda: None, lambda: write(2))
    assert not guard.run_unit(session, rid, lambda: None, lambda: write(3, True))
    assert session.get(m.DynamicPipelineRun, rid).next_sequence == 2
    assert session.scalar(text("SHOW statement_timeout")) == '0'
    assert not guard.run_unit(session, rid, lambda: None, lambda: pytest.fail('backoff'))
    now = guard.monotonic()
    monkeypatch.setattr(guard, 'monotonic', lambda: now + 60)
    assert guard.run_unit(session, rid, lambda: None, lambda: write(3))
    assert session.get(m.DynamicPipelineRun, rid).next_sequence == 3
