"""Native report values are bounded applied inputs, NOT immutable job proofs."""
from contextlib import contextmanager
from datetime import datetime, timezone
import csv
import io
import json
import time
from types import SimpleNamespace

import pytest
from sqlalchemy import create_engine, event, select, text

from app import console_read_models as rm, console_export_report_values as values
from app import console_export_inputs as inputs, console_export_jobs as jobs
from test_cost_pricing_reads_postgres import pricing_postgres

AT=datetime(2026,12,5,18,tzinfo=timezone.utc)


def metadata(kind='waves',identity=31,**changes):
    row=dict(id=identity,name='Fonte,"ação"\r\n測試😀' if kind=='sources' else 'wave,"teste"\n',
        source_id=11,status='TRANSFERRING',predicted_transfer_seconds=19.9)
    row.update(changes)
    return values.encode(kind,row)


def applied(kind,identity,**changes):
    return dict(metadata(kind,identity,**changes),s=changes.get('source_id',11),t=changes.get('status','TRANSFERRING'))


@pytest.fixture(params=['sqlite','postgresql'])
def native(request):
    engine=create_engine('sqlite+pysqlite:///:memory:') if request.param=='sqlite' else request.getfixturevalue('pricing_postgres')
    rm.metadata.create_all(engine)
    rm.scopes.metadata.create_all(engine)
    rm.facts.metadata.create_all(engine)
    with engine.begin() as connection:
        connection.execute(rm.control.insert().values(id=1,tenant_id='native-values',capture_enabled=True,
            baseline_complete=True,generation='a'*32,version=17,state='SHADOW',updated_at=AT,consecutive_failures=0))
        for kind,identity in [('sources',11),('waves',31)]:
            connection.execute(rm.ledger.insert().values(tenant_id='native-values',entity_type=kind,
                entity_id=identity,payload_json=rm.dumps(applied(kind,identity))))
    yield SimpleNamespace(engine=engine,backend=request.param)
    if request.param=='sqlite':engine.dispose()


@contextmanager
def unit(native,*,entities=1000,bytes=inputs.MAX_UNIT_BYTES):
    with rm.projection_transaction(native.engine) as connection:
        deadline=time.monotonic()+10
        connection.info['console_projection_budget']=(connection.get_transaction(),deadline)
        budget=inputs.Budget(entities,bytes,deadline)
        yield connection,rm.state(connection),budget


def test_metadata_exact_unicode_fields_legacy_integer_conversion_and_no_unknown_data():
    payload=metadata(secret='must-not-copy',endpoint='https://private.test',predicted_transfer_seconds=None)
    packet=values.packet('waves',dict(payload,s=11,t='TRANSFERRING'),31)
    assert packet==dict(id=31,source_id=11,name='wave,"teste"\n',status='TRANSFERRING',predicted_transfer_service_seconds=0)
    assert 'must-not-copy' not in json.dumps(payload)
    assert values.packet('waves',applied('waves',31),31)['predicted_transfer_service_seconds']==19


@pytest.mark.parametrize('change',[dict(id=True),dict(name='x'*129),dict(status='x'*65),dict(source_id=0),
    dict(predicted_transfer_seconds=float('nan')),dict(predicted_transfer_seconds=float('inf')),
    dict(predicted_transfer_seconds=-1),dict(name='bad\ud800')])
def test_known_invalid_metadata_is_not_replayed_forever_or_silently_defaulted(change):
    result=metadata(**change)
    assert result==dict(source_report_metadata_version=1,source_report_metadata=None)
    with pytest.raises(jobs.Unavailable,match='METADATA_INVALID'):
        values.packet('waves',dict(result,s=11,t='TRANSFERRING'),31)


@pytest.mark.parametrize('version',[None,True,999])
def test_old_future_and_boolean_contracts_are_not_accepted(version):
    payload=applied('waves',31)
    if version is None:payload.pop('source_report_metadata_version')
    else:payload['source_report_metadata_version']=version
    with pytest.raises(values.UpgradePending):values.packet('waves',payload,31)


def test_applied_read_never_looks_up_later_domain_fields(native):
    with unit(native) as (connection,current,budget):
        # Domain tables do not even exist in this fixture.
        assert values.read_metadata(connection,current,'sources',11,budget)['name']=='Fonte,"ação"\r\n測試😀'
        assert values.read_metadata(connection,current,'waves',31,budget)['predicted_transfer_service_seconds']==19
        assert values.read_metadata(connection,current,'waves',999,budget) is None
        assert budget.used_entities==3


def test_missing_root_budget_namespace_and_resource_exhaustion_fail_before_values(native):
    with native.engine.begin() as connection:
        budget=inputs.Budget(10,inputs.MAX_UNIT_BYTES,time.monotonic()+1)
        with pytest.raises(jobs.Unavailable,match='ROOT_UNIT_REQUIRED'):
            values.read_metadata(connection,rm.state(connection),'waves',31,budget)
    with unit(native,bytes=1) as (connection,current,budget):
        with pytest.raises(inputs.Deferred):values.read_metadata(connection,current,'waves',31,budget)
    with unit(native) as (connection,current,budget):
        with pytest.raises(jobs.Unavailable,match='ROOT_UNAVAILABLE'):
            values.read_metadata(connection,dict(current,tenant_id='foreign'),'waves',31,budget)


def test_large_other_source_contract_does_not_force_a_small_metadata_limit(native):
    payload=applied('sources',11);payload['other_completion_basis']='x'*300000
    with native.engine.begin() as connection:
        connection.execute(rm.ledger.update().where(rm.ledger.c.entity_type=='sources').values(payload_json=rm.dumps(payload)))
    with unit(native) as (connection,current,budget):
        packet=values.read_metadata(connection,current,'sources',11,budget)
        assert 'other_completion_basis' not in packet


def test_character_bound_is_charged_as_worst_case_utf8_before_the_driver_read(native):
    statements=[]
    def observe(_c,_cur,sql,*_args):statements.append(sql.lower())
    event.listen(native.engine,'before_cursor_execute',observe)
    try:
        with unit(native,bytes=2*values.MAX_SOURCE_LEDGER) as (connection,current,budget):
            with pytest.raises(inputs.Deferred):values.read_metadata(connection,current,'sources',11,budget)
    finally:event.remove(native.engine,'before_cursor_execute',observe)
    assert not any('from '+rm.ledger.name in sql for sql in statements)


def test_root_payload_query_selects_bounded_private_metadata_aliases(native):
    with native.engine.begin() as connection:
        connection.execute(text('CREATE TABLE sources(id BIGINT PRIMARY KEY,name TEXT)'))
        connection.execute(text('CREATE TABLE waves(id BIGINT PRIMARY KEY,source_id BIGINT,name TEXT,status TEXT,predicted_transfer_seconds FLOAT)'))
        connection.execute(text('INSERT INTO sources VALUES(11,:name)'),dict(name='source'))
        connection.execute(text('INSERT INTO waves VALUES(31,11,:name,:state,19.9)'),dict(name='wave',state='TRANSFERRING'))
        packet=rm._payloads(connection,[dict(entity_type='sources',entity_id=11),dict(entity_type='waves',entity_id=31)])
        assert values.packet('sources',packet['sources',11],11)['name']=='source'
        assert values.packet('waves',packet['waves',31],31)['name']=='wave'
        # Inspect the new SQL projections independently of legacy consumers.
        connection.execute(text('UPDATE waves SET name=:name,status=:status'),dict(name='x'*200000,status='y'*200000))
        projection=','.join(values.columns('waves',{'name','status','predicted_transfer_seconds'}))
        result=connection.execute(text('SELECT '+projection+' FROM waves WHERE id=31')).mappings().one()
        assert len(result['export_report_name'])==129 and len(result['export_report_status'])==65
        assert values.encode('waves',dict(result,id=31,source_id=11))['source_report_metadata'] is None


def test_paid_cell_pages_advance_over_many_irrelevant_dimensions_without_count_or_aggregate(native):
    rows=[]
    for index in range(230):
        rows.append(dict(tenant_id='native-values',scope_type='wave',scope_id=31,
            dimension=f'attempt:{index:06d}',metrics_json='not-json-do-not-fetch'))
    for state,count in [('DISCOVERED',2),('TRANSFERRED',3),('FAILED',1)]:
        metric=dict(objects=count,bytes=count*(2**60),**({'transferred_objects':count,'transferred_bytes':count*(2**60)}
            if state=='TRANSFERRED' else {'failed_objects':count} if state=='FAILED' else {}))
        rows.append(dict(tenant_id='native-values',scope_type='wave',scope_id=31,dimension='all:'+state+':CUSTOM',metrics_json=rm.dumps(metric)))
    with native.engine.begin() as connection:connection.execute(rm.cells.insert(),rows)
    total=values.empty_totals();after='';seen=0;statements=[]
    def observe(_c,_cur,sql,*_a):statements.append(sql.lower())
    event.listen(native.engine,'before_cursor_execute',observe)
    try:
        while True:
            with unit(native,entities=17) as (connection,current,budget):
                page=values.read_cell_page(connection,current,31,after,budget,limit=17)
                assert budget.used_entities==17 and len(page)<=17
                if not page:break
                assert all(row['body'] is None for row in page if not row['dimension'].startswith('all:'))
                total=values.fold(total,page);after=page[-1]['dimension'];seen+=len(page)
    finally:event.remove(native.engine,'before_cursor_execute',observe)
    assert seen==233 and total==dict(objects=6,bytes=6*(2**60),transferred_objects=3,
        transferred_bytes=3*(2**60),failed_objects=1)
    assert not any(part in sql for sql in statements for part in ('sum(', 'count(', 'like ', 'from objects','from sources','from waves'))


def test_exact_sparse_times_and_native_csv_row_match_legacy_format(native):
    stamp=lambda raw:datetime.fromisoformat(raw).replace(tzinfo=timezone.utc)
    rows=[dict(tenant_id='native-values',entity_type=kind,entity_id=index,source_id=11,wave_id=31,
        attempted=False,pending=False,scheduled=False,expiry_accounted=True,**fields)
        for index,(kind,fields) in enumerate([
            ('objects',dict(requested_at=stamp('2026-12-01T10:00:00.123456'),restored_at=stamp('2026-12-02T11:00:00'))),
            ('objects',dict(requested_at=stamp('2026-12-01T10:30:00'),restored_at=stamp('2026-12-03T12:00:00'))),
            ('transfer_lane_segments',dict(started_at=stamp('2026-12-03T13:00:00'),completed_at=stamp('2026-12-03T13:00:19.800000'))),
        ],1)]
    # executemany keys must be uniform; irrelevant nullable fields stay NULL.
    for row in rows:
        for name in rm.facts.TIMES:row.setdefault(name,None)
    with native.engine.begin() as connection:connection.execute(rm.facts.facts.insert(),rows)
    with unit(native) as (connection,current,budget):
        times=values.read_times(connection,current,31,budget)
        source=values.read_metadata(connection,current,'sources',11,budget)
        wave=values.read_metadata(connection,current,'waves',31,budget)
    total=dict(objects=9007199254740993,bytes=2**70,transferred_objects=1,transferred_bytes=1,failed_objects=0)
    result=values.csv_values(source,wave,total,times)
    assert result==[source['name'],31,wave['name'],'TRANSFERRING',9007199254740993,2**70,1,1,0,
        '2026-12-01 10:00:00.123456+00:00','2026-12-02 11:00:00+00:00','2026-12-03 12:00:00+00:00',
        int((stamp('2026-12-03T12:00:00')-stamp('2026-12-01T10:00:00.123456')).total_seconds()),19,19,'EXCLUSIVE_LANE_SERVICE']
    out=io.StringIO(newline='');csv.writer(out).writerow(result)
    assert out.getvalue().endswith('\r\n') and '9007199254740993' in out.getvalue()


@pytest.mark.parametrize('value',[True,-1,2**127])
def test_invalid_numeric_cells_are_not_zero_or_float_rounding(value):
    with pytest.raises(jobs.Unavailable):
        values.fold(values.empty_totals(),[dict(dimension='all:FAILED:STANDARD',body=json.dumps(dict(objects=1,bytes=value)))])
