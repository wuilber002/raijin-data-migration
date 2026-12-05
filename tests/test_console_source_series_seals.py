"""Dense coverage includes inputs which do not contribute any plotted point."""
import time

import pytest
from sqlalchemy import select,update

from app import console_read_models as rm,console_source_series_inputs as capture
from test_console_source_series_inputs import (model,base_model,context_model,frame_model,receipt_model,
    pricing_postgres,root,seed,seal,segment,payload,mutate)


def certifying(engine,generation):
    for _ in range(100):
        with root(engine) as (connection,current):
            if capture._get(connection,current,generation)['state']=='CERTIFYING':return
            capture.advance(connection,current,generation,limit=1)
    pytest.fail('Capture did not reach its certification phase')


def test_dense_seal_covers_absences_and_foreign_before_images_not_just_plotted_source_rows(model):
    generation=seed(model,{1:segment(),1000:segment(source_id=2)}, {})
    with root(model) as (connection,current):
        mutate(connection,current,capture.KINDS[0],1,None)
        mutate(connection,current,capture.KINDS[0],7,payload(capture.KINDS[0],1,**segment()))
        mutate(connection,current,capture.KINDS[0],1000,payload(capture.KINDS[0],1,**segment()))
    seal(model,generation)
    with root(model) as (connection,current):
        header=capture._get(connection,current,generation)
        receipt=capture.certificates.require(connection,current,header)
        assert receipt['row_count']==3
        rows=list(connection.execute(select(capture.rows).where(*capture._key(capture.rows,current,generation))).mappings())
        assert {(row['entity_id'],row['present'],row['source_id']) for row in rows}=={
            (1,True,1),(7,False,None),(1000,True,2)}
        assert set(capture.page(connection,current,generation,capture.KINDS[0])['items'])=={1}


@pytest.mark.parametrize('phase',['initialization','finalization'])
def test_certificate_and_capture_header_rollback_together_on_expired_paid_page(model,monkeypatch,phase):
    generation=seed(model,{1:segment()}, {})
    certifying(model,generation)
    with root(model) as (connection,current):
        if phase=='finalization':capture.advance(connection,current,generation,limit=100)
        before_header=capture._get(connection,current,generation)
        before=list(connection.execute(select(capture.certificates.seals)))
        original=capture.certificates._checksum
        def expired(row):
            result=original(row)
            connection.info['console_projection_budget']=(connection.get_transaction(),0)
            return result
        monkeypatch.setattr(capture.certificates,'_checksum',expired)
        with pytest.raises(rm.ProjectionUnavailable):capture.advance(connection,current,generation,limit=100)
        monkeypatch.setattr(capture.certificates,'_checksum',original)
        connection.info['console_projection_budget']=(connection.get_transaction(),time.monotonic()+2)
        assert capture._get(connection,current,generation)==before_header
        assert list(connection.execute(select(capture.certificates.seals)))==before
    seal(model,generation)


def test_certifying_releases_capture_head_but_cancellation_never_aborts_a_new_owner(model):
    generation=seed(model,{1:segment()}, {})
    certifying(model,generation)
    with root(model) as (connection,current):
        assert capture._head(connection,current)['capturing_generation'] is None
        new=capture.begin(connection,current,1)['generation']
        capture.abort(connection,current,generation,ValueError())
        assert capture._head(connection,current)['capturing_generation']==new
        assert capture._get(connection,current,generation)['state']=='ABORTED'
        assert capture._get(connection,current,new)['state']=='CAPTURING'
    seal(model,new)


@pytest.mark.parametrize('change',[dict(protocol=999),dict(source_version=2**62),dict(checksum='f'*64)])
def test_corrupt_or_future_certificate_is_not_read_or_rewritten(model,change):
    generation=seed(model,{1:segment()}, {})
    seal(model,generation)
    with root(model) as (connection,current):
        connection.execute(update(capture.certificates.seals).values(**change))
        before=list(connection.execute(select(capture.certificates.seals)))
        with pytest.raises(rm.ProjectionUnavailable):capture._get(connection,current,generation)
        with pytest.raises(rm.ProjectionUnavailable):capture.page(connection,current,generation,capture.KINDS[0])
        assert list(connection.execute(select(capture.certificates.seals)))==before
