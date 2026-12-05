"""Paid immutable reverse inputs remain readable without any current graph."""
from datetime import timedelta
import time

import pytest
from sqlalchemy import delete,event,select,text,update

from app import console_completion_link_snapshots as snapshots,console_completion_queue_links as links
from app import console_source_completion_builds as builds,console_source_completion_document as document
from app import console_read_models as rm
from test_console_source_completion_document import (model,base_model,context_model,frame_model,receipt_model,
    pricing_postgres,seed,finish,root,mutate,payload,AT)
from test_console_completion_queue_links import collect


def test_consumed_live_values_are_durable_first_images_and_page_rollback_is_atomic(model):
    with root(model) as (connection,current):
        generation=builds.begin(connection,current,1)['generation']
        marker=links._marker(connection,current,generation)
        assert marker['protocol']==links.MATERIALIZED_MARKER
        assert list(connection.scalars(select(links.rows.c.segment_id).where(*links._key(current,generation))))==[0]
    with pytest.raises(RuntimeError,match='after consuming'):
        with root(model) as (connection,current):
            links.page(connection,current,generation,[1,2],limit=2)
            raise RuntimeError('after consuming the paid page')
    with root(model) as (connection,current):
        assert list(connection.scalars(select(links.rows.c.segment_id).where(*links._key(current,generation))))==[0]
    expected,_=collect(model,generation,[1,2],limit=2)
    assert set(expected)=={1,2,1000}  # Includes an unchanged foreign source segment.
    with root(model) as (connection,current):
        before=list(connection.execute(select(links.rows).where(*links._key(current,generation)).order_by(links.rows.c.segment_id)))
        for identity in expected:
            mutate(connection,current,links.KIND,identity,payload(links.KIND,queue_item_id=77,started_at=AT+timedelta(days=9)))
        assert list(connection.execute(select(links.rows).where(*links._key(current,generation)).order_by(links.rows.c.segment_id)))==before
    assert collect(model,generation,[1,2],limit=2)[0]==expected


def test_sealed_reverse_inputs_are_read_only_and_independent_of_deleted_live_graph(model):
    generation,_=seed(model,1)
    finish(model,generation)
    with root(model) as (connection,current):
        baseline=document.result(connection,current,generation)
        expected=links.page(connection,current,generation,[1,2],limit=10)
        manifest=dict(snapshots._row(connection,current,generation))
        assert manifest['state']=='SEALED' and manifest['row_count']==3
        connection.execute(delete(links.rows).where(*links._key(current,links.LIVE)))
        connection.execute(delete(links.replays))
        connection.execute(delete(rm.ledger))
    model.dispose() if model.dialect.name=='postgresql' else None
    statements=[]
    def record(_c,_cu,statement,parameters,*_args):statements.append((' '.join(statement.lower().split()),str(parameters)))
    event.listen(model,'before_cursor_execute',record)
    try:
        with rm.projection_transaction(model) as connection:
            if model.dialect.name=='postgresql':connection.execute(text('SET TRANSACTION READ ONLY'))
            assert rm._lock(connection)
            connection.info['console_projection_budget']=(connection.get_transaction(),time.monotonic()+10)
            current=rm.state(connection)
            assert links.page(connection,current,generation,[1,2],limit=10)==expected
            assert document.result(connection,current,generation)==baseline
            assert dict(snapshots._row(connection,current,generation))==manifest
    finally:event.remove(model,'before_cursor_execute',record)
    assert not any(sql.startswith(('insert ','update ','delete ')) for sql,_params in statements)
    assert not any(' from '+name+' ' in sql for sql,_params in statements for name in ('console_entity_ledger','objects','transfer_queue_items','console_completion_queue_replays'))
    assert not any(links.LIVE in parameters for _sql,parameters in statements)
    with root(model) as (connection,current):
        with pytest.raises(rm.ProjectionUnavailable,match='cobertura'):
            links.page(connection,current,generation,[1000],limit=1)
        queue=dict(connection.execute(select(builds.queues).where(builds.queues.c.queue_id==1)).mappings().one())
        connection.execute(builds.queues.insert().values(**dict(queue,queue_id=1000,links_done=True)))
        # A forged derived flag cannot certify an unrelated/missing input.
        with pytest.raises(rm.ProjectionUnavailable,match='congelados'):
            links.page(connection,current,generation,[1000],limit=1)


@pytest.mark.parametrize('fault',['missing','future','wrong_owner','checksum','unfinished','rehashed_data','frontier'])
def test_incomplete_or_unknown_manifest_never_repairs_from_live_or_publishes_zero(model,fault):
    generation,_=seed(model,0);finish(model,generation)
    with root(model) as (connection,current):
        if fault=='missing':connection.execute(delete(snapshots.manifests))
        else:
            row=dict(snapshots._row(connection,current,generation))
            if fault=='future':row['protocol']=9
            elif fault=='wrong_owner':row['source_id']=2
            elif fault=='unfinished':row['state']='BUILDING'
            elif fault=='rehashed_data':row['data_sha256']='f'*64
            elif fault=='frontier':row.update(ceiling_id=row['ceiling_id']+1,cursor_id=row['cursor_id']+1)
            else:row['checksum']='f'*64
            if fault!='checksum':row['checksum']=snapshots._checksum(row)
            connection.execute(update(snapshots.manifests).values(**row))
        before=list(connection.execute(select(snapshots.manifests)))
        with pytest.raises(rm.ProjectionUnavailable):document.result(connection,current,generation)
        assert list(connection.execute(select(snapshots.manifests)))==before


@pytest.mark.parametrize('fault',['crash','deadline'])
def test_manifest_page_digest_cursor_and_source_phase_rollback_together(model,monkeypatch,fault):
    generation,_=seed(model,0)
    from test_console_source_completion_builds import drive
    drive(model,generation,target='LINK_CERTIFICATE',limit=10)
    with root(model) as (connection,current):
        assert builds.advance(connection,current,generation,limit=1)==1  # Empty header only.
        before=dict(snapshots._row(connection,current,generation))
    original=snapshots.advance
    def fail(connection,current,generation,**kwargs):
        result=original(connection,current,generation,**kwargs)
        assert snapshots._row(connection,current,generation)['row_count']>0
        if fault=='crash':raise RuntimeError('manifest fault after write')
        connection.info['console_projection_budget']=(connection.get_transaction(),0)
        builds.frames._check(connection,current,kwargs['limit'])
        return result
    monkeypatch.setattr(snapshots,'advance',fail)
    with root(model) as (connection,current):
        with pytest.raises(RuntimeError if fault=='crash' else rm.ProjectionUnavailable):
            builds.advance(connection,current,generation,limit=1)
        assert dict(snapshots._row(connection,current,generation))==before
        assert builds._get(connection,current,generation)['phase']=='LINK_CERTIFICATE'
    monkeypatch.setattr(snapshots,'advance',original)
    finish(model,generation)
    with root(model) as (connection,current):assert document.result(connection,current,generation)['statistics']['available']


def test_legacy_sparse_marker_preserves_old_signature_but_does_not_authorize_closed_graph(model):
    generation,_=seed(model,0)
    with root(model) as (connection,current):
        connection.execute(update(links.rows).where(*links._key(current,generation),links.rows.c.segment_id==0)
            .values(protocol=links.VERSION))
    finish(model,generation)
    with root(model) as (connection,current):
        assert snapshots.fingerprint(connection,current,generation) is None
        assert snapshots._row(connection,current,generation) is None
        assert document.result(connection,current,generation)['statistics']['available']
        with pytest.raises(rm.ProjectionUnavailable,match='legado'):
            links.page(connection,current,generation,[1],limit=1)


def test_real_completed_point_retirement_deletes_marker_v2_and_null_root_data_in_bounded_units(model):
    from app import console_source_completion_driver as driver,console_source_completion_retention as retention
    generation,_=seed(model,1);finish(model,generation)
    with root(model) as (connection,current):
        driver.metadata.create_all(connection)
        driver.watch.metadata.create_all(connection)
        retention.metadata.create_all(connection)
        canonical=list(connection.execute(select(rm.completion_texts.documents)))
        live=list(connection.execute(select(links.rows).where(*links._key(current,links.LIVE))))
        retention.retire(connection,current,generation,1)
        connection.execute(update(retention.retired).values(not_before=AT-timedelta(days=1)))
    for _ in range(300):
        with root(model) as (connection,current):
            assert retention.advance(connection,current,limit=1)==1
            intent=connection.execute(select(retention.retired)).mappings().first()
            if intent is None:break
            assert intent['state']=='WORKING',dict(intent)
        if model.dialect.name=='postgresql':model.dispose()
    else:pytest.fail('Actual source point retirement did not complete')
    with model.connect() as connection:
        for index in range(len(retention.TABLE_NAMES)):
            table=retention._table(index)
            assert connection.execute(select(table.c.generation).where(table.c.generation==generation)).first() is None
        assert list(connection.execute(select(rm.completion_texts.documents)))==canonical
        assert list(connection.execute(select(links.rows).where(*links._key(current,links.LIVE))))==live


@pytest.mark.parametrize('fault',['marker','data','manifest'])
def test_retirement_preserves_unknown_reverse_protocols_before_deleting_any_page(model,fault):
    from app import console_source_completion_retention as retention
    generation,_=seed(model,0);finish(model,generation)
    with root(model) as (connection,current):
        table=snapshots.manifests if fault=='manifest' else links.rows
        condition=links.rows.c.segment_id==(0 if fault=='marker' else 1) if table is links.rows else True
        connection.execute(update(table).where(table.c.generation==generation,condition).values(protocol=99))
        before=list(connection.execute(select(table).where(table.c.generation==generation)))
        with pytest.raises((rm.ProjectionUnavailable,ValueError)):
            retention._page(connection,current,dict(generation=generation,source_id=1,cursor_json='[]'),table,100)
        assert list(connection.execute(select(table).where(table.c.generation==generation)))==before
