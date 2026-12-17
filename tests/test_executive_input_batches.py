"""Bounded inbox locking: fewer round trips, same exact candidate admission."""
import json
import time

import pytest
from sqlalchemy import and_, delete, event, select, text, update

from app import console_executive_readiness as ready, console_read_models as rm
from test_executive_round_robin import rotation_db, seed
from test_cost_pricing_reads_postgres import pricing_postgres


def inbox(connection,current,source,count=200):
    stamp=rm.now()
    connection.execute(rm.changes.insert(),[dict(tenant_id=current['tenant_id'],
        entity_type='objects',entity_id=i,source_id=source,previous_source_id=source,
        bootstrap=False,queued_at=stamp,changed_at=stamp) for i in range(1,count+1)])


def per_key_reference(connection,current,source,limit):
    """Pre-candidate implementation, retained ONLY as a test reference."""
    table=rm.changes
    predicates=[table.c.source_id==source['id'],table.c.previous_source_id==source['id'],
        and_(table.c.entity_type=='sources',table.c.entity_id==source['id'])]
    if source.get('migration_project_id') is not None:
        predicates.append(and_(table.c.entity_type=='migration_projects',table.c.entity_id==source['migration_project_id']))
    if source.get('aws_connection_id') is not None:
        predicates.append(and_(table.c.entity_type=='aws_connections',table.c.entity_id==source['aws_connection_id']))
    rows,seen,spent=[],set(),0
    for owner in rm.capture_namespace.input_tenants(current):
        for predicate in predicates:
            if spent>=limit:return rows,spent-len(rows)
            for row in connection.execute(select(table).where(table.c.tenant_id==owner,predicate).limit(limit-spent)).mappings():
                key=row['tenant_id'],row['entity_type'],row['entity_id']
                if key in seen:continue
                seen.add(key);spent+=1
                query=select(table).where(table.c.tenant_id==key[0],table.c.entity_type==key[1],table.c.entity_id==key[2])
                if connection.dialect.name=='postgresql':query=query.with_for_update(skip_locked=True)
                actual=connection.execute(query).mappings().first()
                if actual is not None:rows.append(actual)
    return rows,spent-len(rows)


def test_batch_lock_matches_reference_with_constant_query_count(rotation_db,record_property):
    db,current=rotation_db
    with db.begin() as connection:
        source=seed(connection,current,1,count=0)
        inbox(connection,current,1)
    evidence={}
    expected=None
    for name,method in [('per_key',per_key_reference),('batch',ready._inputs)]:
        queries=[]
        def observe(_c,_cursor,statement,*_args):queries.append(statement)
        with db.connect() as connection:
            transaction=connection.begin()
            event.listen(connection,'before_cursor_execute',observe)
            try:
                started=time.perf_counter()
                rows,overhead=method(connection,current,source,200)
                elapsed=time.perf_counter()-started
            finally:
                event.remove(connection,'before_cursor_execute',observe)
                transaction.rollback()
        actual={row['entity_id'] for row in rows}
        expected=expected or actual
        assert actual==expected==set(range(1,201)) and overhead==0
        evidence[name]=dict(sql=len(queries),objects=len(rows),seconds=round(elapsed,6))
    assert evidence['per_key']['sql']==201
    assert evidence['batch']['sql']==2
    record_property('input_batch_comparison',json.dumps(dict(backend=db.dialect.name,results=evidence)))
    print('Executive input batch comparison: '+json.dumps(dict(backend=db.dialect.name,results=evidence),sort_keys=True))


def test_duplicate_predicates_never_duplicate_receipts_or_exceed_limit(rotation_db):
    db,current=rotation_db
    with db.begin() as connection:
        source=seed(connection,current,1,count=0)
        inbox(connection,current,1,6)
        rows,overhead=ready._inputs(connection,current,source,9)
        assert len(rows)==6 and overhead==0
        assert len({row['entity_id'] for row in rows})==6
        assert ready._inputs(connection,current,source,0)==([],0)


def test_batch_lock_is_not_an_implicit_acknowledgement(rotation_db):
    db,current=rotation_db
    with db.begin() as connection:
        source=seed(connection,current,1,count=0)
        inbox(connection,current,1,8)
    with pytest.raises(RuntimeError),db.begin() as connection:
        assert len(ready._inputs(connection,current,source,4)[0])==4
        raise RuntimeError('Roll back the whole unit')
    with db.begin() as connection:
        rows,overhead=ready._inputs(connection,current,source,8)
        assert {row['entity_id'] for row in rows}==set(range(1,9)) and overhead==0


def test_priority_capture_locks_are_included_in_telemetry(rotation_db):
    from app import console_preparation_timing as timing
    db,current=rotation_db
    if db.dialect.name!='postgresql':pytest.skip('PostgreSQL row-lock measurement')
    with db.begin() as connection:
        source=seed(connection,current,1,count=0)
        inbox(connection,current,1,2)
    with timing.capture() as trace:
        with rm.projection_transaction(db) as connection:
            rows,overhead=ready._inputs(connection,current,source,2)
            assert len(rows)==2 and overhead==0
        measurement=trace.snapshot()
    assert timing.valid(measurement)
    assert measurement['capture_lock_upper_bound_seconds'] >= 0


def test_batch_keys_preserve_capture_namespaces(rotation_db,monkeypatch):
    db,current=rotation_db
    with db.begin() as connection:
        source=seed(connection,current,1,count=0)
        inbox(connection,current,1,2)
        inbox(connection,dict(current,tenant_id='other'),1,2)
    monkeypatch.setattr(rm.capture_namespace,'input_tenants',lambda _current:['rr','other'])
    with db.begin() as connection:
        rows,overhead=ready._inputs(connection,current,source,4)
    assert {(row['tenant_id'],row['entity_id']) for row in rows}=={
        ('rr',1),('rr',2),('other',1),('other',2)}
    assert overhead==0


def test_metadata_without_source_and_mixed_entity_kinds_keep_exact_keys(rotation_db):
    db,current=rotation_db
    stamp=rm.now()
    with db.begin() as connection:
        source=dict(seed(connection,current,1,count=0),aws_connection_id=3)
        entries=[('objects',7,1),('sources',1,None),('migration_projects',1,None),('aws_connections',3,None),
            ('objects',99,2),('sources',2,None)]
        connection.execute(rm.changes.insert(),[dict(tenant_id='rr',entity_type=kind,
            entity_id=identity,source_id=source_id,previous_source_id=None,
            bootstrap=False,queued_at=stamp,changed_at=stamp) for kind,identity,source_id in entries])
        rows,overhead=ready._inputs(connection,current,source,10)
    assert {(row['entity_type'],row['entity_id']) for row in rows}=={
        ('objects',7),('sources',1),('migration_projects',1),('aws_connections',3)}
    assert overhead==0


def test_postgres_locked_prefix_is_charged_not_replenished(rotation_db):
    db,current=rotation_db
    if db.dialect.name!='postgresql':pytest.skip('Real row locks require PostgreSQL')
    with db.begin() as connection:
        source=seed(connection,current,1,count=0)
        inbox(connection,current,1,200)
        candidates=list(connection.execute(select(rm.changes.c.entity_id).where(
            rm.changes.c.tenant_id==current['tenant_id'],rm.changes.c.source_id==1).limit(12)).scalars())
    with db.begin() as blocker:
        blocker.execute(select(rm.changes).where(rm.changes.c.tenant_id==current['tenant_id'],
            rm.changes.c.entity_id.in_(candidates[:8])).with_for_update())
        with db.begin() as connection:
            connection.exec_driver_sql("SET LOCAL statement_timeout='2s'")
            rows,overhead=ready._inputs(connection,current,source,12)
            assert {row['entity_id'] for row in rows}==set(candidates[8:])
            assert len(rows)==4 and overhead==8
    with db.begin() as connection:
        rows,overhead=ready._inputs(connection,current,source,12)
        assert len(rows)==12 and overhead==0


def test_postgres_returns_current_row_not_stale_candidate(rotation_db):
    db,current=rotation_db
    if db.dialect.name!='postgresql':pytest.skip('Concurrent capture refresh requires PostgreSQL')
    with db.begin() as connection:
        source=seed(connection,current,1,count=0)
        inbox(connection,current,1,2)
    refreshed=[]
    with db.begin() as connection:
        def after_candidate(_c,_cursor,statement,*_args):
            if not refreshed and 'LIMIT' in statement and 'console_read_changes' in statement:
                refreshed.append(True)
                with db.begin() as producer:
                    producer.execute(update(rm.changes).where(rm.changes.c.tenant_id==current['tenant_id'],
                        rm.changes.c.entity_id==1).values(source_id=2))
        event.listen(connection,'after_cursor_execute',after_candidate)
        try:rows,overhead=ready._inputs(connection,current,source,2)
        finally:event.remove(connection,'after_cursor_execute',after_candidate)
    assert refreshed and overhead==0
    assert next(row for row in rows if row['entity_id']==1)['source_id']==2


def test_postgres_deleted_candidate_is_overhead_not_replenished(rotation_db):
    db,current=rotation_db
    if db.dialect.name!='postgresql':pytest.skip('Concurrent delete requires PostgreSQL')
    with db.begin() as connection:
        source=seed(connection,current,1,count=0)
        inbox(connection,current,1,8)
        candidate=connection.scalar(select(rm.changes.c.entity_id).where(rm.changes.c.tenant_id=='rr').limit(1))
    deleted=[]
    with db.begin() as connection:
        def after_candidate(_c,_cursor,statement,*_args):
            if not deleted and 'LIMIT' in statement and 'console_read_changes' in statement:
                deleted.append(True)
                with db.begin() as producer:
                    producer.execute(delete(rm.changes).where(rm.changes.c.tenant_id=='rr',
                        rm.changes.c.entity_id==candidate))
        event.listen(connection,'after_cursor_execute',after_candidate)
        try:rows,overhead=ready._inputs(connection,current,source,1)
        finally:event.remove(connection,'after_cursor_execute',after_candidate)
    assert deleted and rows==[] and overhead==1


@pytest.mark.parametrize('plan_mode',['literal','generic'])
def test_postgres_exact_candidate_lookup_uses_an_index(rotation_db,plan_mode,record_property):
    db,current=rotation_db
    if db.dialect.name!='postgresql':pytest.skip('PostgreSQL query-plan check')
    with db.begin() as connection:
        seed(connection,current,1,count=0)
        inbox(connection,current,1,10000)
        connection.execute(text('ANALYZE console_read_changes'))
        query=ready._input_lock_query(connection,current['tenant_id'],[('objects',identity) for identity in range(1,201)])
        if plan_mode=='literal':
            statement=str(query.compile(dialect=connection.dialect,compile_kwargs={'literal_binds':True}))
            plan=connection.execute(text('EXPLAIN (FORMAT JSON) '+statement)).scalar_one()[0]['Plan']
        else:
            from sqlalchemy.dialects import postgresql
            dialect=postgresql.dialect(paramstyle='numeric_dollar')
            compiled=query.compile(dialect=dialect)
            names=compiled.positiontup
            signature=','.join(compiled.binds[name].type.compile(dialect=dialect) for name in names)
            arguments=','.join(compiled.render_literal_value(compiled.params[name],compiled.binds[name].type)
                for name in names)
            connection.execute(text("SET LOCAL plan_cache_mode='force_generic_plan'"))
            connection.exec_driver_sql('PREPARE kei_inputs ('+signature+') AS '+str(compiled))
            try:
                plan=connection.exec_driver_sql('EXPLAIN (FORMAT JSON) EXECUTE kei_inputs ('+arguments+')').scalar_one()[0]['Plan']
            finally:connection.exec_driver_sql('DEALLOCATE kei_inputs')
    def walk(node):
        yield node
        for child in node.get('Plans',[]):yield from walk(child)
    nodes=list(walk(plan))
    scans=[node for node in nodes if node.get('Relation Name')=='console_read_changes']
    assert scans and not any(node['Node Type']=='Seq Scan' for node in scans)
    assert any('Index' in node['Node Type'] for node in nodes)
    record_property('input_batch_plan',json.dumps(dict(mode=plan_mode,candidates=200,inbox_rows=10000,
        nodes=[node['Node Type'] for node in nodes],
        indexes=sorted({node['Index Name'] for node in nodes if 'Index Name' in node}))))
