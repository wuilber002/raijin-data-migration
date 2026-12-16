"""Exercise the opt-in wave fence against actual Root-produced coverage."""
import pytest
import time
from fastapi.encoders import jsonable_encoder
from sqlalchemy import event, text, update

import test_maintenance_http  # Initialise isolated application settings.
from app import main, console_read_models as rm, console_read_panels as panels
from app import console_source_raw_preparation as preparation, console_source_raw_closure as closure
from app import console_project_wave_status_epoch as tracker, console_project_summary_pages as pages
from app import console_project_source_membership_epoch as membership
from test_console_source_completion_watch_root import model, report_model, cost_model, pricing_postgres, prepared_geometry, root


def test_real_root_coverage_and_wave_status_fence(model,record_property):
    if model.dialect.name != 'postgresql':
        pytest.skip('Requires PostgreSQL')
    with model.begin() as connection:
        connection.execute(text('CREATE INDEX IF NOT EXISTS test_project_wave_fence_idx ON waves (source_id,id)'))
        connection.execute(text('CREATE INDEX IF NOT EXISTS test_project_source_fence_idx ON sources (migration_project_id,id)'))
    preparation.request(model)
    for _ in range(80):
        rm.consume(model, batch_size=100, budget_seconds=2)
        with model.connect() as connection:
            if preparation.ready(connection, rm.state(connection)):
                break
    else:
        pytest.fail('Root did not prepare raw tracking')
    closure.request(model, 1, max_members=1000)
    for _ in range(220):
        rm.consume(model, batch_size=100, budget_seconds=2)
        with model.connect() as connection:
            result = closure.status(connection, rm.state(connection), 1)
        if result['state'] not in {'WORKING', 'BACKOFF'}:
            break
    else:
        pytest.fail('Root did not finish coverage')
    assert result['closure_complete'], result
    with root(model) as (connection, _current):
        tracker.install(connection)
        tracker.enroll(connection, 1)
        membership.install(connection)
        project_receipt=membership.enroll(connection,1)
    with model.connect() as connection:
        current = rm.state(connection)
        fence = pages.wave_fence(connection, current, 1)
        assert pages.wave_fence_unchanged(connection, current, fence)
    with root(model) as (connection, current):
        page = pages.advance_fenced_checkpoint(connection, current, 1, 1, requested_version=1, receipt=fence, limit=1)
        assert page['counts']
        pages.discard_checkpoint(connection,current,1,1)
        complete=pages.advance_project_fenced_checkpoint(connection,current,1,1,requested_version=2,
            wave_receipt=fence,project_receipt=project_receipt)
        assert complete['done']
        comparison=pages.read_private_wave_checkpoints(connection,current,1,requested_version=2,
            project_receipt=project_receipt,wave_receipts=[fence])
        assert comparison['by_status']==complete['counts']
        assert comparison['total']==sum(complete['counts'].values()) and comparison['complete'] is False
        with panels.building(connection,current['tenant_id']) as view:
            candidate=panels.build_payload(view.session,'project-summary',1)
        rm._store(connection,current,'ui/project-summary',1,current['version'],jsonable_encoder(candidate))
        statements=[]
        def capture(_c,_cursor,sql,*_args):statements.append(sql)
        event.listen(connection,'before_cursor_execute',capture)
        started=time.monotonic()
        try:
            result=pages.compare_private_project_waves(connection,current,1,requested_version=2,
                project_receipt=project_receipt,wave_receipts=[fence])
        finally:event.remove(connection,'before_cursor_execute',capture)
        record_property('private_wave_compare_sql_statements',len(statements))
        record_property('private_wave_compare_seconds',time.monotonic()-started)
        groups={'catalog':0,'fence_data':0,'other':0}
        for statement in statements:
            sql=' '.join(statement.lower().split())
            if any(name in sql for name in ('pg_catalog','pg_trigger','pg_proc','pg_namespace','pg_get_','information_schema')):
                groups['catalog']+=1
            elif any(name in sql for name in ('console_source_raw','console_project_wave_status','console_project_source_membership')):
                groups['fence_data']+=1
            else:groups['other']+=1
        for name,count in groups.items():record_property('private_wave_compare_'+name,count)
        assert result['matches'] and result['complete'] is False
    with model.begin() as connection:
        connection.execute(update(main.Wave).where(main.Wave.id == 1).values(status='RESTORING'))
    with model.connect() as connection:
        current = rm.state(connection)
        assert closure.ready(connection, current, 1)
        assert not pages.wave_fence_unchanged(connection, current, fence)
        updated = pages.wave_fence(connection, current, 1)
    with root(model) as (connection,current):
        with pytest.raises(pages.CheckpointChanged,match='fence changed'):
            pages.compare_private_project_waves(connection,current,1,requested_version=2,
                project_receipt=project_receipt,wave_receipts=[fence])
    with model.begin() as connection:
        connection.execute(main.Wave.__table__.insert().values(id=987654, source_id=1, name='new fence wave',
            max_bytes=10, restore_days=3, restore_tier='BULK', status='DRAFT'))
    with model.connect() as connection:
        assert not pages.wave_fence_unchanged(connection, rm.state(connection), updated)
