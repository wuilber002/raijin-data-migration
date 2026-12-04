"""Actual Root packet capture, direct SQL semantics and explicit upgrade budget."""
import json

import pytest
from sqlalchemy import delete,func,select,update
from sqlalchemy.orm import Session

from app import main,console_read_models as rm,console_completion_events as events
from app import console_source_completion_builds as builds
from test_console_completion_geometry import report_model,cost_model,pricing_postgres,prepared_geometry,root,AT
from test_console_source_completion_builds import drive
from test_console_read_models import settle


def seed(engine):
    with Session(engine) as session:
        session.add(main.Source(id=2,name='Other direct owner',s3_bucket='other',destination_bucket='dest',aws_region='sa-east-1',
            aws_connection_id=1,migration_project_id=1))
        session.flush()
        session.add_all([main.Event(id=identity,kind=events.RECOVERY if identity != 40 else 'UNRELATED',
            source_id=source,wave_id=1,message='Not copied to the completion index',created_at=AT)
            for identity,source in ((10,1),(20,None),(30,2),(40,1))])
        session.commit()
    settle(engine)


def native(engine,source):
    with Session(engine) as session:
        return session.scalar(select(func.count(main.Event.id)).where(main.Event.source_id == source,main.Event.kind == events.RECOVERY))


def test_real_root_never_inherits_event_owner_from_wave_and_freezes_the_counter_before_new_events(report_model):
    seed(report_model)
    expected = {source:native(report_model,source) for source in (1,2)}
    with root(report_model) as (connection,current):
        raw = connection.scalar(select(rm.ledger.c.payload_json).where(rm.ledger.c.tenant_id == current['tenant_id'],
            rm.ledger.c.entity_type == 'events',rm.ledger.c.entity_id == 20))
        value = json.loads(raw)
        assert value['s'] == 1 and value['completion_event_input']['source_id'] is None
        assert events.total(connection,current,1) == expected[1] == 1
        assert events.total(connection,current,2) == expected[2] == 1
        generation = builds.begin(connection,current,1)['generation']
    with Session(report_model) as session:
        session.add(main.Event(id=50,kind=events.RECOVERY,source_id=1,wave_id=1,message='new recovery',created_at=AT))
        session.execute(update(main.Event).where(main.Event.id == 30).values(source_id=1))
        session.commit()
    settle(report_model)
    if report_model.dialect.name == 'postgresql': report_model.dispose()
    job = drive(report_model,generation,limit=64)
    assert job['summary']['lease_recovery_events'] == 1
    expected = {source:native(report_model,source) for source in (1,2)}
    with root(report_model) as (connection,current):
        assert events.total(connection,current,1) == expected[1] == 3
        assert events.total(connection,current,2) == expected[2] == 0


def test_counter_quarantine_preserves_future_data_but_does_not_stop_unrelated_root_apply(report_model):
    seed(report_model)
    with report_model.begin() as connection:
        connection.execute(update(events.counts).where(events.counts.c.source_id == 1).values(protocol=99))
        previous = list(connection.execute(select(events.counts)))
    with Session(report_model) as session:
        session.add(main.Event(id=50,kind=events.RECOVERY,source_id=1,wave_id=1,message='new recovery',created_at=AT))
        original = session.get(main.ObjectRecord,1)
        size = original.size_bytes+7; original.size_bytes = size
        session.commit()
    settle(report_model)
    with report_model.connect() as connection:
        current = rm.state(connection)
        assert list(connection.execute(select(events.counts))) == previous
        assert events.diagnostics(connection,current)['state'] == 'QUARANTINED'
        assert not events.work_pending(connection,current)
        with pytest.raises(rm.ProjectionUnavailable): events.total(connection,current,1)
        raw = connection.scalar(select(rm.ledger.c.payload_json).where(rm.ledger.c.tenant_id == current['tenant_id'],
            rm.ledger.c.entity_type == 'objects',rm.ledger.c.entity_id == 1))
        assert json.loads(raw)['b'] == size
        assert connection.scalar(select(rm.ledger.c.entity_id).where(rm.ledger.c.tenant_id == current['tenant_id'],
            rm.ledger.c.entity_type == 'events',rm.ledger.c.entity_id == 50)) == 50


def test_upgrade_is_explicit_receipted_and_one_entity_reserved_turn_does_not_consume_the_busy_inbox(report_model):
    seed(report_model)
    with root(report_model) as (connection,current):
        for table in (events.replays,events.rows,events.counts): connection.execute(delete(table))
        values = list(connection.execute(select(rm.ledger.c.entity_id,rm.ledger.c.payload_json).where(
            rm.ledger.c.tenant_id == current['tenant_id'],rm.ledger.c.entity_type == 'events')))
        for identity,raw in values:
            packet = json.loads(raw); packet.pop('completion_event_version'); packet.pop('completion_event_input')
            connection.execute(update(rm.ledger).where(rm.ledger.c.tenant_id == current['tenant_id'],
                rm.ledger.c.entity_type == 'events',rm.ledger.c.entity_id == identity).values(payload_json=rm.dumps(packet)))
        with pytest.raises(rm.ProjectionUnavailable): events.total(connection,current,1)
        with pytest.raises(rm.ProjectionUnavailable,match='Recuperação'): builds.begin(connection,current,1)
        assert builds.contexts._head(connection,current) is None
    result = events.prepare(report_model)
    assert result['state'] == 'WAITING_RECEIPTS'
    for _ in range(12):
        with report_model.begin() as connection:
            current = rm.state(connection)
            if events.ready(connection,current): break
            if events.work_pending(connection,current):
                connection.execute(update(rm.control).where(rm.control.c.id == 1).values(version=256))
                rm.enqueue(connection,current,'objects',1)
                before = list(connection.execute(select(rm.changes).where(rm.changes.c.entity_type == 'objects')))
                reserved = True
            else: reserved = False
        unit = rm.consume(report_model,batch_size=1,budget_seconds=30)
        assert unit['processed']+unit['inventory_processed'] <= 1
        if reserved:
            assert unit['processed'] == 0 and unit['completion_event_processed'] == 1
            with report_model.connect() as connection:
                assert all(row in list(connection.execute(select(rm.changes))) for row in before)
    else: pytest.fail('Direct Event replay did not reach its finite exact receipts')
    expected = {source:native(report_model,source) for source in (1,2)}
    with report_model.connect() as connection:
        current = rm.state(connection)
        assert events.ready(connection,current)
        assert events.total(connection,current,1) == expected[1]
        assert events.total(connection,current,2) == expected[2]


def test_administrative_preparation_obeys_maintenance_without_leaving_intent(report_model):
    from app import maintenance
    with report_model.begin() as connection: connection.execute(delete(events.replays))
    maintenance.enter(report_model,actor='fixture',reason='Event replay must not bypass maintenance')
    with pytest.raises(rm.ProjectionUnavailable,match='manutenção'): events.prepare(report_model)
    with report_model.connect() as connection:
        assert events._control(connection,rm.state(connection)) is None
