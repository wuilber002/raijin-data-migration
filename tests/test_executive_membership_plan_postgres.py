"""Optional synthetic PostgreSQL probe; not a production performance gate."""
import os
from unittest.mock import patch

import pytest
from sqlalchemy import event, text

from app import console_read_models as rm
from test_executive_incremental_efficiency import catalog
from test_cost_pricing_reads_postgres import pricing_postgres

pytestmark=pytest.mark.skipif(os.getenv('RAIJIN_TEST_BENCHMARKS')!='1',reason='Opt-in synthetic plan probe')


def test_membership_query_filters_unrelated_projects_in_actual_publication(catalog):
    engine,current=catalog
    if engine.dialect.name!='postgresql':pytest.skip('PostgreSQL plan probe')
    with engine.begin() as connection:
        connection.execute(text("INSERT INTO migration_projects SELECT n,'project-'||n FROM generate_series(100,199) n"))
        connection.execute(text('INSERT INTO sources (id,migration_project_id) '
            'SELECT 10000+n,100+(n/100) FROM generate_series(0,9999) n'))
        connection.execute(text('CREATE INDEX test_source_project ON sources (migration_project_id)'))
        connection.execute(text('ANALYZE sources'))
    captured=[]
    def observe(_connection,_cursor,statement,parameters,_context,_many):
        if statement.startswith('SELECT id,migration_project_id FROM sources WHERE'):
            captured.append((statement,parameters))
    event.listen(engine,'before_cursor_execute',observe)
    try:
        with engine.begin() as connection, patch.object(rm,'executive_contract',side_effect=lambda *_a:dict(sources=[])) as build:
            rm._publish_projects(connection,current,{('source',10017)},2)
            assert [call.args[0]['id'] for call in build.call_args_list]==[100]
    finally:event.remove(engine,'before_cursor_execute',observe)
    assert len(captured)==1
    statement,parameters=captured[0]
    with engine.connect() as connection:
        members=connection.exec_driver_sql(statement,parameters).all()
        assert len(members)==100 and {project for _source,project in members}=={100}
        assert connection.scalar(text('SELECT count(*) FROM sources'))==10004
        plan=connection.exec_driver_sql('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) '+statement,parameters).scalar_one()
    print('synthetic_membership_plan=',plan)
