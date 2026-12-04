"""Compare every completed-report field with the actual legacy SQL result."""
from datetime import datetime,timedelta
import json
from uuid import uuid4

from sqlalchemy import update
from sqlalchemy.orm import Session

from app import main,console_read_models as rm,console_completion_texts as texts
from app import console_source_completion_builds as builds,console_source_completion_document as document
from app import console_completion_windows as windows
from test_console_completion_geometry import report_model,cost_model,pricing_postgres,prepared_geometry,root,AT
from test_console_read_models import settle
from test_console_source_completion_document import finish


def normalized(value):
    if isinstance(value,dict):
        return {key:windows._time(item).isoformat() if item is not None and key in {
            'at','estimate_created_at','destination_validated_at'} else normalized(item) for key,item in value.items()}
    if isinstance(value,list):return [normalized(item) for item in value]
    if isinstance(value,datetime):return windows._time(value).isoformat()
    return value


def test_complete_document_matches_every_native_field_and_frozen_full_reason_after_later_writes(report_model,monkeypatch):
    monkeypatch.setattr(texts,'LOCK_ID',uuid4().int % 2**63)
    with Session(report_model) as session:
        session.execute(update(main.Source).where(main.Source.id == 1).values(status='DISCOVERED',
            completion_estimate_json=json.dumps(dict(schema=3,link_mbps=0,planning_mbps=900.25,
                planning_basis='UNCAPPED_COLD_START_ESTIMATE',planner='historic',
                restore_forecast={'bulk':{'first_seconds':1.5,'complete_seconds':86400.25}})),
            completion_estimate_created_at=AT-timedelta(days=1),completion_estimated_transfer_seconds=0.,
            destination_validation_status='DIFFERENT',destination_validation_at=AT,
            destination_missing_count=2,destination_size_mismatch_count=3,
            destination_metadata_mismatch_count=4,destination_extra_count=5))
        session.execute(update(main.RuntimeSettings).where(main.RuntimeSettings.id == 1).values(
            max_throughput_mbps=9000,continuous_transfer_min_marginal_gain_mbps=7.5))
        session.execute(update(main.ObjectRecord).where(main.ObjectRecord.source_id == 1).values(
            state='VERIFIED',delivery_integrity_status='OCI_ACCEPTED'))
        session.execute(update(main.TransferDispatchBatch).where(main.TransferDispatchBatch.id == 1).values(
            worker_target=4,observed_lane_mbps=200.25,host_capacity_reason='host 😀 '*2000+'original tail',
            autoscale_reason='original decision',observed_per_raiju_mbps=50.0625,marginal_gain_mbps=-.12345))
        session.execute(update(main.TransferDispatchBatch).where(main.TransferDispatchBatch.id == 2).values(
            worker_target=8,observed_lane_mbps=400.75,host_capacity_reason=None,autoscale_reason='',host_capacity_factor=0))
        session.add(main.Event(kind='CONTINUOUS_TRANSFER_LEASES_RECOVERED',source_id=1,wave_id=None,message='direct source'))
        session.add(main.Event(kind='CONTINUOUS_TRANSFER_LEASES_RECOVERED',source_id=None,wave_id=1,message='wave only'))
        session.commit()
    settle(report_model)
    for identity in (1,2):assert texts.normalize(report_model,identity,budget_seconds=30)['state'] == 'NORMALIZED'
    settle(report_model)
    with Session(report_model) as session:
        native=normalized(main.source_completion_report(1,session=session))
    assert native['available'] and native['telemetry']['lease_recovery_events'] == 1
    with root(report_model) as (connection,current):generation=builds.begin(connection,current,1)['generation']
    with report_model.begin() as connection:
        connection.execute(update(main.Source).where(main.Source.id == 1).values(status='DISCOVERING',
            completion_estimate_json='{"schema":3,"link_mbps":99999}',destination_missing_count=900))
        connection.execute(update(main.RuntimeSettings).where(main.RuntimeSettings.id == 1).values(
            max_throughput_mbps=99999,continuous_transfer_min_marginal_gain_mbps=999))
        connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.source_id == 1).values(state='FAILED',size_bytes=17))
        connection.execute(update(main.TransferDispatchBatch).where(main.TransferDispatchBatch.id == 1).values(
            worker_target=999,host_capacity_reason='new host',autoscale_reason='new decision'))
    assert texts.normalize(report_model,1,budget_seconds=30)['state'] == 'NORMALIZED'
    settle(report_model)
    if report_model.dialect.name == 'postgresql':report_model.dispose()
    finish(report_model,generation)
    with report_model.connect() as connection:
        current=rm.state(connection)
        result=document.result(connection,current,generation)
        actual=result['statistics']
        for ordinal,point in enumerate(actual['autoscaling']['curve']):
            ref=point.pop('text_reference')
            parts=[document.text_part(connection,current,generation,ordinal,part)['body'] for part in range(ref['parts'])]
            reasons=json.loads(''.join(parts))
            point.update(host_reason=reasons['host_capacity_reason'],reason=reasons['autoscale_reason'])
    assert normalized(actual) == native
