"""Whole source coverage in paid wave publications; GET only reads pages."""
from datetime import datetime,timedelta,timezone
import json
import time

import pytest
from fastapi import HTTPException
from fastapi.encoders import jsonable_encoder
from sqlalchemy import delete,event,select,text,update

from app import main,console_read_models as rm,console_read_panels as panels,console_read_facts as facts
from app import console_source_report_pages as pages,console_source_report_metadata as metadata
from test_console_export_native_root import root,fixture,pricing_postgres
from test_console_read_models import settle


def test_wave_byte_totals_accept_sparse_zero_but_refuse_invalid_sizes():
    from types import SimpleNamespace
    class Connection:
        def execute(self, query):
            return [('all:TRANSFERRED:STANDARD', json.dumps(packet))]
    view = SimpleNamespace(connection=Connection(), tenant='test')
    packet = rm._metrics(dict(b=0, t='TRANSFERRED'))
    assert pages._totals(view, 1, metrics=('objects',))['objects'] == 1
    for metrics in (pages.METRICS, ('objects', 'bytes')):
        assert pages._totals(view, 1, metrics=metrics)['bytes'] == 0
        for invalid in (None, False, -1, '0', 2**127):
            packet['bytes'] = invalid
            with pytest.raises(rm.ProjectionUnavailable):
                pages._totals(view, 1, metrics=metrics)
        del packet['bytes']
    packet['bytes'] = 0
    assert pages._totals(view, 1)['bytes'] == 0


def test_legacy_report_batches_match_independent_wave_queries(root, monkeypatch):
    engine, factory, _, source = root
    now = datetime(2026, 12, 27, tzinfo=timezone.utc)
    monkeypatch.setattr(main, 'utcnow', lambda: now)
    with factory.begin() as session:
        waves = [main.Wave(source_id=source, name=f'report-{i}', max_bytes=1000,
                           restore_days=3, restore_tier='STANDARD', status='TRANSFER_DRAINING')
                 for i in range(101)]
        session.add_all(waves)
        session.flush()
        for index, state in enumerate(('FAILED', 'TRANSFERRED', 'VERIFIED', 'RESTORED')):
            session.add(main.ObjectRecord(source_id=source, wave_id=waves[0].id,
                object_key=f'legacy-{index}', size_bytes=index+1, state=state,
                restore_requested_at=now-timedelta(days=4) if index < 3 else None,
                restored_at=now-timedelta(days=3-index), restore_expires_at=now))
        session.add(main.ObjectRecord(source_id=source, wave_id=waves[-1].id,
            object_key='tail', size_bytes=17, state='TRANSFERRED'))
        session.flush()
        expected = [main.source_report_wave_reference(wave, session) for wave in waves]
    statements = []
    def capture(_conn, _cursor, sql, *_):
        statements.append(' '.join(sql.lower().split()))
    event.listen(engine, 'before_cursor_execute', capture)
    try:
        with factory() as session:
            actual = main.source_report(source, session)['waves']
    finally:
        event.remove(engine, 'before_cursor_execute', capture)
    assert jsonable_encoder(actual) == jsonable_encoder(expected)
    assert actual[0]['restore']['expired_objects'] == 1
    assert actual[0]['restore']['available_objects'] == 3
    assert actual[1]['objects'] == 0 and actual[-1]['transferred_bytes'] == 17
    for table in ('objects', 'transfer_lane_segments'):
        reads = [sql for sql in statements if f'from {table} ' in sql]
        assert len(reads) == 2 and all('group by' in sql for sql in reads)


@pytest.fixture
def report(root):
    engine,factory,project,source=root
    with factory.begin() as session:
        waves=[main.Wave(source_id=source,name=f'wave-{index}',max_bytes=1024**4,restore_days=7,restore_tier='BULK',
            planned_restore_at=datetime(2026,12,5,tzinfo=timezone.utc),
            planned_transfer_start_at=datetime(2026,12,6,tzinfo=timezone.utc),predicted_transfer_seconds=123.8)
            for index in range(23)]
        session.add_all(waves);session.flush()
        for obj in session.scalars(select(main.ObjectRecord).where(main.ObjectRecord.source_id==source)):
            obj.wave_id=waves[0].id
        ids=[wave.id for wave in waves]
    # Each of the 23 waves schedules independent report and monitor jobs.
    settle(engine, max_turns=200)
    with factory() as session:expected=jsonable_encoder(main.source_report(source,session))
    return engine,factory,source,ids,expected


def test_root_publishes_header_and_one_wave_per_job_without_full_source_array(report,monkeypatch):
    engine,factory,source,ids,expected=report
    with engine.connect() as connection:
        head=rm.published_payload(connection,'ui/source-report',source)
        assert head['report_protocol']==2 and 'waves' not in head
        assert head['source']==expected['source']
        for wave_id,wanted in zip(ids,expected['waves']):
            actual=rm.published_payload(connection,pages.ROW_SCOPE,wave_id)
            assert actual['source_id']==source
            assert panels._canonical(actual['wave'])==panels._canonical(wanted)
        statements=[]
        def observe(_c,_cur,sql,*_a):statements.append(' '.join(sql.lower().split()))
        event.listen(connection,'before_cursor_execute',observe)
        try:
            with panels.building(connection,rm.state(connection)['tenant_id']) as view:
                produced=pages.row(view,ids[0])
        finally:event.remove(connection,'before_cursor_execute',observe)
        assert panels._canonical(produced['wave'])==panels._canonical(expected['waves'][0])
        assert not any(marker in sql for sql in statements for marker in (
            'from objects','from waves','from transfer_queue_items','from transfer_lane_segments',
            'count(','sum('))
        assert any('limit ' in sql for sql in statements if 'from console_read_cells' in sql)
    def forbidden(*_a,**_k):pytest.fail('Root called the legacy whole-source report')
    with monkeypatch.context() as patch:
        patch.setattr(main,'source_report',forbidden)
        with factory.begin() as session:session.get(main.Source,source).name='changed'
        settle(engine)
    assert panels.configure_reader(engine,'source-report',source,promote=True)['waves_checked']==23


def test_promoted_pages_preserve_every_wave_field_and_never_read_original_inventory(report):
    engine,factory,source,ids,expected=report
    result=panels.configure_reader(engine,'source-report',source,promote=True)
    assert result['matches'] and result['report_protocol']==2
    queries=[]
    def observe(_c,_cur,sql,*_a):queries.append(' '.join(sql.lower().split()))
    event.listen(engine,'before_cursor_execute',observe)
    try:
        with factory() as session:
            first=main.source_report(source,session)
            second=main.source_report(source,session,after=first['pagination']['next'])
            assert first['pagination']['consistency']=='LIVE_PUBLISHED_ROWS'
            assert len(first['waves'])==20 and len(second['waves'])==3 and second['pagination']['next'] is None
            assert panels._canonical(first['waves']+second['waves'])==panels._canonical(expected['waves'])
            assert len(first['pagination']['wave_points'])==20
            with pytest.raises(HTTPException) as invalid:main.source_report(source,session,after='invalid')
            assert invalid.value.status_code==409
            with pytest.raises(HTTPException) as invalid:main.source_report(source,session,limit=21)
            assert invalid.value.status_code==422
    finally:event.remove(engine,'before_cursor_execute',observe)
    assert not any(marker in sql for sql in queries for marker in (
        'from objects','from waves','from source_prefixes','from transfer_lane_segments','from transfer_queue_items',
        'from console_read_cells','count(','sum(','insert ','update ','delete '))


def test_missing_row_or_unknown_header_never_falls_back_or_enqueues_work(report):
    engine,factory,source,ids,_expected=report
    panels.configure_reader(engine,'source-report',source,promote=True)
    with engine.begin() as connection:
        connection.execute(delete(rm.snapshots).where(rm.snapshots.c.scope_type==pages.ROW_SCOPE,rm.snapshots.c.scope_id==ids[0]))
    with factory() as session,pytest.raises(HTTPException) as error:main.source_report(source,session)
    assert error.value.status_code==503
    with engine.begin() as connection:
        assert list(connection.execute(select(facts.panel_jobs)))==[]
        connection.execute(update(rm.snapshots).where(rm.snapshots.c.scope_type=='ui/source-report').values(payload_json='{"report_protocol":999}'))
    with factory() as session,pytest.raises(HTTPException) as error:main.source_report(source,session)
    assert error.value.status_code==503


def test_planning_changes_and_deletion_refresh_only_paid_rows(report):
    engine,factory,source,ids,_expected=report
    panels.configure_reader(engine,'source-report',source,promote=True)
    with factory.begin() as session:
        session.get(main.Wave,ids[0]).planned_transfer_start_at=datetime(2027,1,1,tzinfo=timezone.utc)
        session.delete(session.get(main.Wave,ids[-1]))
    settle(engine)
    with factory() as session:
        page=main.source_report(source,session)
        assert page['waves'][0]['planned_transfer_start_at'].startswith('2027-01-01')
        last=main.source_report(source,session,after=page['pagination']['next'])
        assert [wave['wave_id'] for wave in last['waves']]==ids[20:-1]
    with engine.connect() as connection:
        assert connection.execute(select(rm.snapshots.c.scope_id).where(rm.snapshots.c.scope_type==pages.ROW_SCOPE,
            rm.snapshots.c.scope_id==ids[-1])).first() is None


def test_full_reference_does_not_promote_a_matching_prefix_with_later_corrupt_row(report):
    engine,_factory,source,ids,_expected=report
    with pytest.raises(rm.ProjectionUnavailable,match='tempo'):
        pages.configure_reader(engine,source,promote=True,budget_seconds=1e-9)
    with engine.connect() as connection:
        assert not rm.route_enabled(connection,'source-report',source)
    with engine.begin() as connection:
        row=connection.execute(select(rm.snapshots).where(rm.snapshots.c.scope_type==pages.ROW_SCOPE,
            rm.snapshots.c.scope_id==ids[-1])).mappings().one()
        value=json.loads(row['payload_json']);value['wave']['objects']=1
        connection.execute(update(rm.snapshots).where(rm.snapshots.c.scope_type==pages.ROW_SCOPE,
            rm.snapshots.c.scope_id==ids[-1]).values(payload_json=json.dumps(value)))
    with pytest.raises(rm.ProjectionUnavailable,match='Divergência'):
        panels.configure_reader(engine,'source-report',source,promote=True)
    with engine.connect() as connection:
        assert not rm.route_enabled(connection,'source-report',source)


def test_cursor_is_bound_to_source_and_root_generation(report):
    engine,factory,source,_ids,_expected=report
    panels.configure_reader(engine,'source-report',source,promote=True)
    with factory() as session:token=main.source_report(source,session)['pagination']['next']
    with engine.connect() as connection:
        current=rm.state(connection)
        for alternate,identity in ((current,source+1),(dict(current,generation='f'*32),source)):
            with pytest.raises(HTTPException):pages._after(token,alternate,identity)


def test_planning_metadata_distinguishes_missing_and_known_invalid():
    assert metadata.needs_replay({}) and metadata.needs_replay({'source_report_planning_version':True})
    value=metadata.encode('waves',dict(planned_restore_at=None,planned_transfer_start_at=None))
    assert metadata.packet(value)==dict(planned_restore_at=None,planned_transfer_start_at=None)
    invalid=metadata.encode('waves',{})
    assert not metadata.needs_replay(invalid)
    with pytest.raises(ValueError):metadata.packet(invalid)
    invalid=metadata.encode('waves',dict(planned_restore_at=True,planned_transfer_start_at=None))
    with pytest.raises(ValueError):metadata.packet(invalid)


@pytest.mark.parametrize('change',[
    dict(requested_objects=2,pending_objects=2),dict(expired_objects=1),
    dict(available_objects=1),dict(pending_objects=1),dict(requested_objects=True),
])
def test_restore_row_rejects_contradictory_or_non_integer_counters(change):
    timing=dict.fromkeys(pages.RESTORE_TIMES)
    timing.update(dict.fromkeys(pages.RESTORE_COUNTS,0),restore_elapsed_seconds=None,
        average_availability_interval_seconds=None)
    timing.update(change)
    value=dict(report_protocol=2,source_id=11,wave=dict(wave_id=31,wave_name='wave',status='RESTORING',
        objects=1,bytes=1000,transferred_objects=0,transferred_bytes=0,failed_objects=0,restore=timing,
        predicted_transfer_seconds=0,predicted_transfer_service_seconds=0,transfer_calendar_elapsed_seconds=None,
        transfer_forecast_basis='EXCLUSIVE_LANE_SERVICE',planned_restore_at=None,planned_transfer_start_at=None))
    with pytest.raises(rm.ProjectionUnavailable):pages.validate_row(value,11,31)


def test_restore_evidence_without_request_is_excluded_and_membership_changes_compensate(root):
    """Keep native CSV edges, paid JSON rows and the independent SQL in agreement.

    Availability observed without a Raijin request must not stretch the restore
    duration or count as an expired request. Adding/removing that request later
    must replace the sparse extrema and the numeric contribution together.
    """
    from app import console_export_inputs as inputs,console_export_report_values as values
    engine,factory,_project,source=root
    now=rm.now();requested=now-timedelta(hours=3)
    with factory.begin() as session:
        wave=main.Wave(source_id=source,name='restore-scope',max_bytes=1024**4,restore_days=7,restore_tier='BULK')
        session.add(wave);session.flush();identity=wave.id
        objects=list(session.scalars(select(main.ObjectRecord).where(main.ObjectRecord.source_id==source)
            .order_by(main.ObjectRecord.id)))
        object_ids=[obj.id for obj in objects]
        for obj in objects:obj.wave_id=identity
        objects[0].restore_requested_at=requested
        objects[0].restored_at=requested+timedelta(seconds=5)
        objects[0].restore_expires_at=now+timedelta(days=1)
        objects[1].restore_requested_at=None
        objects[1].restored_at=requested-timedelta(days=3)
        objects[1].restore_expires_at=now-timedelta(days=2)
        objects[2].restore_requested_at=requested
        objects[2].restored_at=requested+timedelta(seconds=15)
        objects[2].restore_expires_at=now-timedelta(hours=1)

    def verify(count,expired):
        settle(engine)
        with factory() as session:
            session.info['console_projection_validation']=True
            expected=jsonable_encoder(main.restore_timing(session,identity))
        assert expected['requested_objects']==expected['available_objects']==count
        assert expected['expired_objects']==expired
        with engine.connect() as connection:
            actual=rm.published_payload(connection,pages.ROW_SCOPE,identity)['wave']['restore']
        assert panels._canonical(actual)==panels._canonical(expected)
        # Exercise the same sparse timing primitive as the COW native exporter,
        # under its actual per-unit Root resource/admission requirements.
        with rm.projection_transaction(engine) as connection:
            deadline=time.monotonic()+10
            connection.info['console_projection_budget']=(connection.get_transaction(),deadline)
            observed=values.read_times(connection,rm.state(connection),identity,
                inputs.Budget(10,inputs.MAX_UNIT_BYTES,deadline))
        keys=('requested_at','first_available_at','last_available_at')
        assert panels._canonical({key:observed[key] for key in keys})==panels._canonical({key:expected[key] for key in keys})
        assert panels.configure_reader(engine,'source-report',source,promote=True)['matches']

    verify(2,1)
    with factory.begin() as session:
        session.get(main.ObjectRecord,object_ids[1]).restore_requested_at=requested-timedelta(days=4)
    verify(3,2)
    with factory.begin() as session:
        session.get(main.ObjectRecord,object_ids[1]).restore_requested_at=None
        session.get(main.ObjectRecord,object_ids[2]).restore_requested_at=None
    verify(1,0)
