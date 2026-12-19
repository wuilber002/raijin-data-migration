"""Verify what the experimental wave signal does and does not replay."""
import json
import time
from datetime import timedelta

import pytest
from sqlalchemy import delete,select,update

from app import console_flight_board_attempt_epoch as attempt,console_read_models as rm,console_source_raw_epochs as raw,main
from test_console_source_raw_replay import model as root_model,drain,tick
from test_console_report_statistics import report_model
from test_console_cost_adapter import cost_model
from test_cost_pricing_reads_postgres import pricing_postgres


def test_native_attempt_signal_replays_missing_capture_through_real_root(root_model,monkeypatch):
    engine=root_model
    with engine.begin() as connection:
        connection.info['console_projection_budget']=(connection.get_transaction(),time.monotonic()+30)
        attempt.install(connection)
        current=rm.state(connection)
        before=connection.scalar(select(rm.ledger.c.payload_json).where(rm.ledger.c.tenant_id==current['tenant_id'],
            rm.ledger.c.entity_type=='restore_attempts',rm.ledger.c.entity_id==1))
        assert before is not None
        old=connection.scalar(select(main.RestoreAttempt.created_at).where(main.RestoreAttempt.id==1))
        connection.execute(update(main.RestoreAttempt).where(main.RestoreAttempt.id==1)
            .values(created_at=old+timedelta(hours=1)))
        # Controlled experiment: suppress this test row's normal capture to
        # ask whether the native attempt signal independently replays it.
        connection.execute(delete(rm.changes).where(rm.changes.c.entity_type=='restore_attempts',rm.changes.c.entity_id==1))
    with engine.connect() as connection:
        assert raw.pending(connection,1)
    original=raw.acknowledge
    def fail_after_ack(connection,receipts):
        result=original(connection,receipts)
        if any(row['kind']=='restore_attempts' for row in receipts):
            raise RuntimeError('attempt ACK fault')
        return result
    monkeypatch.setattr(raw,'acknowledge',fail_after_ack)
    for _ in range(30):
        try:tick(engine,limit=12)
        except RuntimeError as error:
            assert str(error)=='attempt ACK fault'
            break
    else:pytest.fail('Root did not reach the attempt receipt')
    with engine.connect() as connection:
        after_rollback=connection.scalar(select(rm.ledger.c.payload_json).where(rm.ledger.c.tenant_id==current['tenant_id'],
            rm.ledger.c.entity_type=='restore_attempts',rm.ledger.c.entity_id==1))
        assert json.loads(after_rollback)==json.loads(before) and raw.pending(connection,1)
    monkeypatch.setattr(raw,'acknowledge',original)
    assert drain(engine,limit=12)>=1
    with engine.connect() as connection:
        assert not raw.pending(connection,1)
        after=connection.scalar(select(rm.ledger.c.payload_json).where(rm.ledger.c.tenant_id==current['tenant_id'],
            rm.ledger.c.entity_type=='restore_attempts',rm.ledger.c.entity_id==1))
        assert json.loads(after)!=json.loads(before)
        assert rm.facts.timestamp(json.loads(after)['board_attempt_created_at'])==rm.facts.timestamp(old+timedelta(hours=1))
        assert connection.scalar(select(main.RestoreAttempt.created_at).where(main.RestoreAttempt.id==1))!=old


def test_legacy_reader_quarantines_attempt_until_explicit_release(root_model,monkeypatch):
    """Models the old receipt validator; not a mixed-binary deployment test."""
    engine=root_model
    with engine.begin() as connection:
        connection.info['console_projection_budget']=(connection.get_transaction(),time.monotonic()+30)
        attempt.install(connection)
        current=rm.state(connection)
        old=connection.scalar(select(main.RestoreAttempt.created_at).where(main.RestoreAttempt.id==1))
        connection.execute(update(main.RestoreAttempt).where(main.RestoreAttempt.id==1)
            .values(created_at=old+timedelta(hours=1)))
        connection.execute(delete(rm.changes).where(rm.changes.c.entity_type=='restore_attempts',rm.changes.c.entity_id==1))
    original=raw._receipt
    def old_validator(row,current,**kwargs):
        if row['kind']=='restore_attempts':raise raw.Unavailable('RAW_EPOCH_RECEIPT_INCOMPATIBLE')
        return original(row,current,**kwargs)
    monkeypatch.setattr(raw,'_receipt',old_validator)
    for _ in range(30):
        tick(engine,limit=12)
        with engine.connect() as connection:
            held=connection.execute(select(raw.changes).where(raw.changes.c.source_id==1,
                raw.changes.c.kind=='restore_attempts',raw.changes.c.identity_id==1)).mappings().first()
            if held and held['schedule_state']=='HELD':break
    else:pytest.fail('Legacy-style validator did not quarantine attempt')
    assert held['hold_reason']=='RECEIPT_INCOMPATIBLE'
    monkeypatch.setattr(raw,'_receipt',original)
    with engine.begin() as connection:
        connection.info['console_projection_budget']=(connection.get_transaction(),time.monotonic()+30)
        assert raw.pending(connection,1)
        assert raw.release_held(connection,[dict(held)])['released']==1
    assert drain(engine,limit=12)>=1
    with engine.connect() as connection:
        packet=connection.scalar(select(rm.ledger.c.payload_json).where(rm.ledger.c.tenant_id==current['tenant_id'],
            rm.ledger.c.entity_type=='restore_attempts',rm.ledger.c.entity_id==1))
        assert rm.facts.timestamp(json.loads(packet)['board_attempt_created_at'])==rm.facts.timestamp(old+timedelta(hours=1))


def test_late_foreign_attempt_enrollment_replays_after_owner_drain(root_model,monkeypatch):
    engine=root_model
    with engine.begin() as connection:
        connection.info['console_projection_budget']=(connection.get_transaction(),time.monotonic()+30)
        attempt.install(connection)
    with engine.begin() as connection:
        connection.execute(main.Source.__table__.insert().values(id=2,name='foreign',s3_bucket='foreign',
            aws_region='sa-east-1',destination_bucket='target',aws_connection_id=1,migration_project_id=1))
        connection.execute(main.Wave.__table__.insert().values(id=4,source_id=2,name='foreign-wave',
            max_bytes=10,restore_days=1,restore_tier='BULK'))
        connection.execute(main.RestoreAttempt.__table__.insert().values(id=91,wave_id=4,aws_region='sa-east-1'))
    drain(engine,limit=12)
    with engine.connect() as connection:before=raw.snapshot(connection,1)
    with engine.begin() as connection:
        connection.execute(update(main.RestoreAttempt).where(main.RestoreAttempt.id==91)
            .values(created_at=main.RestoreAttempt.created_at+timedelta(hours=1)))
        connection.execute(delete(rm.changes).where(rm.changes.c.entity_type=='restore_attempts',rm.changes.c.entity_id==91))
    drain(engine,limit=12)
    with engine.connect() as connection:
        assert raw.unchanged(connection,before) and not raw.pending(connection,1)
    with engine.begin() as connection:
        connection.info['console_projection_budget']=(connection.get_transaction(),time.monotonic()+30)
        result=raw.enroll_and_replay(connection,1,[('waves',4),('wave-objects',4)],
            [('restore_attempts',91)],experimental_attempts=True)
        assert result['replayed']==1 and not result['matches']
    observed=[];original=rm._payloads
    def record(connection,work):
        observed.extend((item['entity_type'],item['entity_id']) for item in work)
        return original(connection,work)
    monkeypatch.setattr(rm,'_payloads',record)
    assert drain(engine,limit=12)>=1
    assert ('restore_attempts',91) in observed
    with engine.connect() as connection:assert not raw.pending(connection,1)
