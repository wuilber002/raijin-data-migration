"""Actual Root -> signed HTTP parent, compared with every native final field."""
import json

from sqlalchemy import select,update
from sqlalchemy.orm import Session

from app import main,console_read_models as rm,console_source_completion_watch as watch
from app import console_source_completion_publication as publication
from test_console_source_completion_watch_root import model,report_model,cost_model,pricing_postgres,prepared_geometry,root,until
from test_console_source_completion_document_root import normalized
from test_console_read_models import settle
from test_console_completion_geometry import AT
from datetime import timedelta


def test_real_root_parent_matches_native_statistics_full_text_and_frozen_graph_without_get_recalculation(model,monkeypatch):
    with model.begin() as connection:
        connection.execute(update(main.TransferLaneSegment).where(main.TransferLaneSegment.id==1).values(
            started_at=AT,completed_at=AT+timedelta(seconds=10),bytes_transferred=17))
    settle(model)
    with Session(model) as session:
        expected=normalized(main.source_completion_report(1,session))
        expected_series=normalized(main.source_throughput_samples(1,buckets=180,session=session))
    watch.configure(model,1,enable=True)
    done=until(model,monkeypatch,lambda row:row['subscription']['state']=='CURRENT')
    with model.begin() as connection:
        current=rm.state(connection)
        rm._upsert(connection,rm.routes,dict(tenant_id=rm.route_owner(current),route=publication.FAMILY,scope_id=1,
            enabled=True,verified_version=current['version'],verified_at=rm.now()),('tenant_id','route','scope_id'),
            ('enabled','verified_version','verified_at'))
    def forbidden(*_a,**_k): raise AssertionError('GET tried to calculate/recompose the report or its series')
    monkeypatch.setattr(main,'source_completion_statistics',forbidden)
    monkeypatch.setattr(publication.document,'result',forbidden)
    monkeypatch.setattr(publication.series,'result',forbidden)
    with Session(model) as session: result=main.source_completion_report(1,session)
    assert result[publication.FIELD]['generation']==done['last_generation']
    assert normalized(result['throughput'])==expected_series
    actual={key:value for key,value in result.items() if key not in {publication.FIELD,'read_model','throughput'}}
    with model.connect() as connection:
        current=rm.state(connection)
        for point in actual['autoscaling']['curve']:
            access=point.pop('text_pages');point.pop('text_reference')
            raw=''.join(publication.text_part(connection,current,1,access['token'],part)['body'] for part in range(access['parts']))
            reasons=json.loads(raw);point.update(host_reason=reasons['host_capacity_reason'],reason=reasons['autoscale_reason'])
    assert normalized(actual)==expected
    # Native data can change without GET silently combining live fields with
    # the old graph or starting another report calculation.
    with model.begin() as connection:
        connection.execute(update(main.Source).where(main.Source.id==1).values(status='DISCOVERING'))
    until(model,monkeypatch,lambda row:row['subscription']['state']=='WAITING')
    with Session(model) as session: stale=main.source_completion_report(1,session)
    assert stale['read_model']['availability']=='STALE'
    assert normalized(stale['throughput'])==expected_series
