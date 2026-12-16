"""Opt-in wave status tracker; isolated PostgreSQL, never an installer on GET."""
import time

import pytest
from sqlalchemy import event, inspect, text, update
from sqlalchemy.orm import Session

import test_maintenance_http  # initialise isolated application settings
from app import (main, console_project_wave_status_epoch as tracker, console_source_raw_epochs as raw,
    console_project_summary_pages as pages, console_source_raw_closure as closure, console_read_models as rm)
from app import console_project_source_fields_epoch as fields_tracker, console_project_source_membership_epoch as membership_tracker
from test_cost_pricing_reads_postgres import pricing_postgres
from test_console_source_raw_closure import model as closure_model, drive, root
from test_console_source_raw_preparation import model as prep_model


def admitted(connection):
    connection.info['console_projection_budget']=(connection.get_transaction(),time.monotonic()+30)


@pytest.mark.parametrize('epoch_tracker', [tracker, fields_tracker, membership_tracker])
def test_tracker_reflects_once_and_rejects_absent_tables(pricing_postgres, monkeypatch, epoch_tracker):
    engine=pricing_postgres
    main.Base.metadata.create_all(engine)
    with engine.begin() as connection:
        admitted(connection)
        epoch_tracker.install(connection)
        real_inspect=epoch_tracker.inspect
        class InspectorWithoutDuplicateProbe:
            def __init__(self, conn): self.inspector=real_inspect(conn)
            def has_table(self, *_args, **_kwargs): pytest.fail('Redundant catalog probe')
            def __getattr__(self, name): return getattr(self.inspector,name)
        monkeypatch.setattr(epoch_tracker,'inspect',InspectorWithoutDuplicateProbe)
        assert epoch_tracker.ready(connection)
        epoch_tracker.epochs.drop(connection)
        assert not epoch_tracker.ready(connection)


def test_setup_requires_explicit_admission_and_does_not_install_on_read(pricing_postgres):
    engine=pricing_postgres;main.Base.metadata.create_all(engine)
    with engine.begin() as connection:
        assert not tracker.ready(connection)
        with pytest.raises(raw.Unavailable,match='EXPLICIT_ADMISSION'):
            tracker.install(connection)
        assert not inspect(connection).has_table(tracker.control.name)
        assert not inspect(connection).has_table(tracker.epochs.name)


def test_status_epochs_track_committed_changes_and_reject_disabled_trigger(pricing_postgres,monkeypatch):
    engine=pricing_postgres;main.Base.metadata.create_all(engine)
    with Session(engine) as session:
        a=main.Source(name='a',s3_bucket='a',aws_region='us-east-1',destination_bucket='a')
        b=main.Source(name='b',s3_bucket='b',aws_region='us-east-1',destination_bucket='b')
        session.add_all([a,b]);session.flush()
        wave=main.Wave(source_id=a.id,name='wave',max_bytes=10,restore_days=3,restore_tier='BULK',status='DRAFT')
        session.add(wave);session.commit();first,second,wave_id=a.id,b.id,wave.id
    with engine.begin() as connection:
        admitted(connection);tracker.install(connection)
        assert tracker.enroll(connection,first)['revision']==0
        assert tracker.enroll(connection,second)['revision']==0
        statements=[]
        def capture(_connection,_cursor,sql,*_args):statements.append(' '.join(sql.lower().split()))
        event.listen(connection,'before_cursor_execute',capture)
        try:batch=tracker.stamps(connection,[first,second])
        finally:event.remove(connection,'before_cursor_execute',capture)
        assert sum('from console_project_wave_status_epochs' in sql for sql in statements)==1
        assert batch=={
            first:tracker.stamp(connection,first),second:tracker.stamp(connection,second)}
        with pytest.raises(raw.Unavailable,match='EPOCH_UNAVAILABLE'):
            tracker.stamps(connection,[first,second,2**60])
        with pytest.raises(ValueError):tracker.stamps(connection,[first,first])
        with pytest.raises(ValueError):tracker.stamps(connection,[True])
        with pytest.raises(ValueError):tracker.stamps(connection,list(range(1,34)))
        with connection.begin_nested() as savepoint:
            connection.execute(update(tracker.epochs).where(tracker.epochs.c.source_id==first).values(tracking='f'*32))
            with pytest.raises(raw.Unavailable,match='EPOCH_UNAVAILABLE'):tracker.stamps(connection,[first,second])
            savepoint.rollback()
    with engine.begin() as connection:
        connection.execute(update(main.Wave).where(main.Wave.id==wave_id).values(name='renamed'))
        assert tracker.stamp(connection,first)['revision']==0
    with engine.connect() as connection:
        transaction=connection.begin()
        connection.execute(update(main.Wave).where(main.Wave.id==wave_id).values(status='RESTORING'))
        assert tracker.stamp(connection,first)['revision']==1
        transaction.rollback()
    with engine.begin() as connection:
        assert tracker.stamp(connection,first)['revision']==0
        connection.execute(update(main.Wave).where(main.Wave.id==wave_id).values(status='RESTORING',source_id=second))
        assert tracker.stamp(connection,first)['revision']==1
        assert tracker.stamp(connection,second)['revision']==1
    with engine.connect() as reader:
        before=tracker.stamp(reader,second)
        with engine.begin() as writer:
            writer.execute(update(main.Wave).where(main.Wave.id==wave_id).values(status='RESTORED'))
        after=tracker.stamp(reader,second)
        assert before['tracking']==after['tracking'] and after['revision']==before['revision']+1
    monkeypatch.setattr(closure,'receipt',lambda _connection,_current,source_id:{'source_id':source_id,'marker':'synthetic'})
    monkeypatch.setattr(closure,'validate_receipt',lambda value,*_args:value)
    monkeypatch.setattr(closure,'unchanged',lambda *_args:True)
    with engine.connect() as reader:
        fence=pages.wave_fence(reader,{'generation':'a'*32},second)
        first_fence=pages.wave_fence(reader,{'generation':'a'*32},first)
        assert pages.wave_fence_unchanged(reader,{'generation':'a'*32},fence)
        assert pages.wave_fences_unchanged(reader,{'generation':'a'*32},[first_fence,fence])
        with engine.begin() as writer:
            writer.execute(update(main.Wave).where(main.Wave.id==wave_id).values(status='TRANSFERRING'))
        assert not pages.wave_fence_unchanged(reader,{'generation':'a'*32},fence)
        assert not pages.wave_fences_unchanged(reader,{'generation':'a'*32},[first_fence,fence])
        assert pages.wave_fences_unchanged(reader,{'generation':'a'*32},[first_fence])
    with engine.connect() as connection:
        transaction=connection.begin()
        connection.execute(text(f'ALTER TABLE waves DISABLE TRIGGER {tracker.TRIGGER}'))
        assert not tracker.ready(connection)
        with pytest.raises(raw.Unavailable,match='TRACKER_UNAVAILABLE'):tracker.stamps(connection,[first,second])
        transaction.rollback()
    with engine.connect() as connection:
        assert tracker.ready(connection)


def test_combined_fence_with_real_original_coverage_detects_status_and_membership(closure_model):
    engine,_tables=closure_model
    with engine.begin() as connection:
        connection.execute(text("ALTER TABLE waves ADD COLUMN status VARCHAR(32) NOT NULL DEFAULT 'DRAFT'"))
        connection.execute(text('CREATE INDEX test_wave_source_id ON waves (source_id,id)'))
    closure.request(engine,1)
    assert drive(engine,limit=100)['closure_complete']
    with root(engine) as (connection,_current):
        tracker.install(connection);tracker.enroll(connection,1)
    with engine.connect() as connection:
        current=rm.state(connection);fence=pages.wave_fence(connection,current,1)
        assert pages.wave_fence_unchanged(connection,current,fence)
    with root(engine) as (connection,current):
        result=pages.advance_fenced_checkpoint(connection,current,7,1,requested_version=1,receipt=fence,limit=1)
        assert result['done'] and result['counts']=={'DRAFT':1}
    with engine.begin() as connection:
        connection.execute(text("UPDATE waves SET status='RESTORING' WHERE id=11"))
    with engine.connect() as connection:
        current=rm.state(connection)
        assert closure.ready(connection,current,1)  # Original tracker does not cover status.
        assert not pages.wave_fence_unchanged(connection,current,fence)
        updated=pages.wave_fence(connection,current,1)
    with root(engine) as (connection,current):
        with pytest.raises(pages.CheckpointChanged):
            pages.advance_fenced_checkpoint(connection,current,7,1,requested_version=1,receipt=fence,limit=1)
    with engine.begin() as connection:
        connection.execute(text("INSERT INTO waves(id,source_id,status) VALUES (33,1,'DRAFT')"))
    with engine.connect() as connection:
        assert not pages.wave_fence_unchanged(connection,rm.state(connection),updated)
