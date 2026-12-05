"""Signed parent reads bind body, scope and point without any producer work."""
import hashlib
import json
from datetime import timedelta

import pytest
from sqlalchemy import event,select,update

from app import console_source_series_publication as publication,console_read_models as rm
from test_console_source_series_driver import (model, input_model,base_model,context_model,frame_model,receipt_model,
    pricing_postgres,root,driver,capture,comparison,replay,unit,drive,mutate,payload,AT,segment,native,seal,drive_kernel)


def prepared(engine):
    driver.configure(engine,1)
    drive(engine,lambda row:row['resolution']>=25,limit=100)
    with root(engine) as (connection,current):
        body,row=publication.read_parent(connection,current,1,24)
        return body,dict(row)


def test_paid_producer_binds_source_resolution_point_and_existing_body(model):
    body,row=prepared(model)
    assert row['signature_protocol']==publication.VERSION
    assert row['checksum']==hashlib.sha256(row['payload_json'].encode('ascii')).hexdigest()
    assert body['source_id']==1 and body['points']
    assert row['published_version']>=row['input_revision']
    assert len(row['signature'])==64 and row['signing_generation']=='c'*32


@pytest.mark.parametrize('change',[
    dict(source_id=2),dict(resolution=25),dict(generation='a'*32),dict(input_revision=0),
    dict(root_generation='e'*32),dict(tenant_id='foreign'),dict(signature_protocol=999),
    dict(published_version=2**62),dict(signing_generation='f'*32),dict(signature='0'*64),
])
def test_wrong_identity_or_future_signature_never_passes_even_with_the_right_body(model,change):
    _body,row=prepared(model)
    with root(model) as (connection,current):
        with pytest.raises(rm.ProjectionUnavailable):publication.verify(connection,current,dict(row,**change))


def test_body_tampering_with_recomputed_checksum_is_not_accepted_as_root_publication(model):
    _body,row=prepared(model)
    value=json.loads(row['payload_json']);value['limit_mbps']=42
    raw=rm.dumps(value)
    row.update(payload_json=raw,checksum=hashlib.sha256(raw.encode('ascii')).hexdigest())
    with root(model) as (connection,current):
        with pytest.raises(rm.ProjectionUnavailable):publication.verify(connection,current,row)


def test_unsigned_legacy_parent_is_not_silently_signed_by_a_read(model):
    _body,row=prepared(model)
    statements=[]
    def record(_c,_cu,sql,*_a):statements.append(sql.lstrip().lower())
    with root(model) as (connection,current):
        connection.execute(update(driver.parents).where(driver.parents.c.resolution==24).values(**dict.fromkeys(publication.FIELDS)))
    event.listen(model,'before_cursor_execute',record)
    try:
        with root(model) as (connection,current):
            with pytest.raises(rm.ProjectionUnavailable):publication.read_parent(connection,current,1,24)
    finally:event.remove(model,'before_cursor_execute',record)
    assert not any(sql.startswith(('insert ','update ','delete ')) for sql in statements)


def test_parent_read_is_bounded_and_readonly_without_kernel_or_live_history(model):
    expected,_row=prepared(model)
    statements=[]
    def record(_c,_cu,sql,*_a):statements.append(sql.lstrip().lower())
    event.listen(model,'before_cursor_execute',record)
    try:
        with model.connect() as connection:
            transaction=connection.begin()
            if model.dialect.name=='postgresql':connection.exec_driver_sql('SET TRANSACTION READ ONLY')
            connection.info.pop('console_projection_budget',None)
            assert publication.read_parent(connection,rm.state(connection),1,24)[0]==expected
            transaction.rollback()
    finally:event.remove(model,'before_cursor_execute',record)
    assert not any(sql.startswith(('insert ','update ','delete ')) for sql in statements)
    assert not any(' from '+table+' ' in sql for sql in statements for table in (
        'objects','transfer_lane_segments','transfer_lane_measurements','console_source_series_input_rows',
        'console_source_series_bins','console_source_series_intervals'))
    assert any('substr(console_source_series_parents.payload_json' in sql for sql in statements)


def test_signing_key_rotation_closes_old_parent_without_repair_or_rebuild(model):
    _body,row=prepared(model)
    with root(model) as (connection,current):
        connection.execute(update(publication.common.signing.control).where(publication.common.signing.control.c.id==1).values(generation='f'*32))
        with pytest.raises(rm.ProjectionUnavailable):publication.verify(connection,current,row)


def test_signature_body_admission_rejects_oversize_before_json_decode(model):
    _body,row=prepared(model)
    row['payload_json']=' '* (driver.MAX_BODY+1)
    with root(model) as (connection,current):
        with pytest.raises(ValueError,match='byte admission'):publication.bind(connection,current,row)


def test_exact_protocol_and_partial_signatures_are_never_accepted(model):
    _body,row=prepared(model)
    with root(model) as (connection,current):
        with pytest.raises(ValueError,match='identity'):publication.bind(connection,current,dict(row,protocol=True))
        for name in publication.FIELDS:
            with pytest.raises(rm.ProjectionUnavailable):publication.verify(connection,current,dict(row,**{name:None}))


def test_shape_duplicate_nonfinite_and_invented_empty_period_are_rejected(model):
    body,_row=prepared(model)
    invalid=[dict(body,coverage=dict(measured_points=99,reconstructed_points=99)),
        dict(body,samples=0,measurement_samples=0,points=[],coverage=dict(measured_points=0,reconstructed_points=0)),
        dict(body,source_id=True),dict(body,measurement_samples=-1),dict(body,unexpected=True)]
    for value in invalid:
        with pytest.raises(ValueError):publication._decode(rm.dumps(value),1,24)
    for raw in ('{"source_id":1,"source_id":1}', '{"limit_mbps":NaN}', '{"limit_mbps":1e999}'):
        with pytest.raises(ValueError):publication._decode(raw,1,24)


@pytest.mark.parametrize('scenario',['empty','reversed','same_time','measured_only','adjacent','large_bytes'])
def test_signature_shape_keeps_native_empty_degenerate_and_large_byte_contracts(monkeypatch,scenario):
    segments={};measurements={}
    if scenario=='reversed':segments={1:segment(end=-1)}
    elif scenario=='same_time':measurements={1:dict(observed_at=AT,aggregate_mbps=1500.,active_workers=2)}
    elif scenario=='measured_only':measurements={identity:dict(observed_at=AT+timedelta(seconds=identity),
        aggregate_mbps=500.+identity,active_workers=identity) for identity in range(1,30)}
    elif scenario=='adjacent':segments={1:segment(),2:segment(2,10,20)}
    elif scenario=='large_bytes':segments={1:segment(size=2**60+3)}
    expected=native(monkeypatch,segments,measurements,24,limit=0)
    assert publication._decode(rm.dumps(expected),1,24)==json.loads(rm.dumps(expected))
