"""Real promoted executive producer -> durable CSV job -> exact download."""
from uuid import uuid4

from sqlalchemy import event, select, text

from app import executive_exports as exports, console_read_models as rm
from app import executive_export_policy as policy
from test_console_executive_export_contract import executive, fixture, pipeline_postgres, pricing_postgres, summary


def test_real_shared_snapshot_to_durable_manual_csv_without_inventory_fallback(executive):
    engine,_factory,project,_sources,_objects=executive
    snapshot=summary(executive)
    with engine.begin() as c:
        exports.install(c)
        policy.install(c)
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
            assert ready['rows']==3
            assert ready['data_generation']==snapshot['read_model']['generation']
            assert ready['data_version']==str(snapshot['read_model']['version'])
            assert exports.download(c,job['id'],7)[1]==exports.csv.render(snapshot).body
    finally:event.remove(engine,'before_cursor_execute',guard)
    assert statements
