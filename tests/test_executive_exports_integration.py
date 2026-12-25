"""Real promoted executive producer -> durable CSV job -> exact download."""
import json
from uuid import uuid4

from sqlalchemy import event, select, text

from app import executive_copy_estimate as estimate, executive_exports as exports, console_read_models as rm
from app import executive_export_policy as policy
from test_console_executive_export_contract import executive, fixture, pipeline_postgres, pricing_postgres, summary


def test_real_shared_snapshot_to_durable_manual_csv_without_inventory_fallback(executive):
    engine,_factory,project,_sources,_objects=executive
    snapshot=summary(executive)
    source=snapshot['sources'][0]
    assert source['inventory_generation']
    durations=dict(remaining_seconds=60,total_seconds=120,preliminary=False)
    copy_points={str(source['source_id']):durations}
    with engine.begin() as c:
        exports.install(c)
        policy.install(c)
        estimate.metadata.create_all(c)
        at=exports.now()
        c.execute(estimate.points.insert().values(project_id=project,tenant_id=rm.state(c)['tenant_id'],
            computed_at=at,checked_at=at,payload_json=json.dumps(dict(total_sources=3,covered_sources=1,
                **durations,sources={str(source['source_id']):dict(generation=source['inventory_generation'],
                                                                 **durations)}))))
    statements=[]
    def guard(_c,_cursor,sql,*_args):
        sql=' '.join(sql.lower().split());statements.append(sql)
        assert not any('from '+name+' ' in sql or 'join '+name+' ' in sql for name in (
            'objects','waves','transfer_queue_items','aws_connections','console_read_cells','console_read_contributions'))
    event.listen(engine,'before_cursor_execute',guard)
    try:
        with exports.transaction(engine) as c:job=exports.enqueue(c,project,7,uuid4().hex)
        assert exports.advance(engine)
        with exports.transaction(engine,readonly=True) as c:
            ready=exports.describe(c,exports.get(c,job['id'],7))
            assert ready['state']=='READY',ready
            assert ready['csv_version']==3
            assert ready['rows']==3
            assert ready['data_generation']==snapshot['read_model']['generation']
            assert ready['data_version']==str(snapshot['read_model']['version'])
            assert exports.download(c,job['id'],7)[1]==exports.csv.render(snapshot,copy_points=copy_points).body
    finally:event.remove(engine,'before_cursor_execute',guard)
    assert statements
