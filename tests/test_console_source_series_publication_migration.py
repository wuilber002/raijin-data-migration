"""Schema 90 adds nullable signatures, not trust, work or reader enrollment."""
import hashlib
import re

import pytest
from sqlalchemy import create_engine,event,select,text,update

from app import main,console_read_models as rm
from app import console_source_series_driver as driver,console_source_series_publication as publication
from app import console_source_series_validation as comparison
from app.production_migrations import migrate,PRODUCTION_SCHEMA_VERSION
from test_cost_pricing_reads_postgres import pricing_postgres
from test_production_migrations import _series_validation_ddl_allowed


@pytest.mark.parametrize('backend',['sqlite','postgres'])
@pytest.mark.parametrize('future_tracking',[False,True])
def test_v90_keeps_legacy_unsigned_parents_and_only_replaces_known_derived_tracking(backend,request,future_tracking):
    engine=create_engine('sqlite+pysqlite:///:memory:') if backend=='sqlite' else request.getfixturevalue('pricing_postgres')
    migrate(engine,main.Base.metadata)
    with engine.begin() as connection:
        from app import console_source_series_reference as originals
        for _family,table,name,operation,_state in originals._states(connection):
            connection.execute(text(f'DROP TRIGGER {name} ON {table.name}' if backend=='postgres' else f'DROP TRIGGER {name}_{operation}'))
            if backend=='postgres':connection.execute(text(f'DROP FUNCTION {name}()'))
        current=rm.state(connection)
        raw='{"legacy":true}'
        connection.execute(driver.parents.insert().values(tenant_id=current['tenant_id'],source_id=1,resolution=24,
            protocol=driver.VERSION,root_generation=current['generation'],generation='a'*32,input_revision=0,
            sampled_at=rm.now(),computed_at=rm.now(),payload_json=raw,checksum=hashlib.sha256(raw.encode()).hexdigest()))
        for _family,table,name,operation,_state in comparison._states(connection):
            connection.execute(text(f'DROP TRIGGER {name} ON {table.name}' if backend=='postgres' else f'DROP TRIGGER {name}_{operation}'))
            if backend=='postgres':connection.execute(text(f'DROP FUNCTION {name}()'))
        for name in publication.FIELDS:connection.execute(text(f'ALTER TABLE {driver.parents.name} DROP COLUMN {name}'))
        for family,table in comparison._sources():
            name='console_series_validation_'+family+'_v1'
            if backend=='postgres':
                connection.execute(text(f'CREATE FUNCTION {name}() RETURNS trigger LANGUAGE plpgsql AS $fn$ BEGIN RETURN NULL; END $fn$'))
                connection.execute(text(f'CREATE TRIGGER {name} AFTER INSERT OR UPDATE OR DELETE ON {table.name} '
                    f'FOR EACH ROW EXECUTE FUNCTION {name}()'))
            else:
                for operation in ('insert','update','delete'):
                    connection.execute(text(f'CREATE TRIGGER {name}_{operation} AFTER {operation} ON {table.name} BEGIN SELECT 1; END'))
        if future_tracking:connection.execute(update(comparison.tracking).values(protocol=999))
        tracking_before=dict(connection.execute(select(comparison.tracking)).mappings().one())
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=90'))
        history=list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions ORDER BY version')))
        preserved=(rm.control,rm.routes,rm.changes,driver.jobs,comparison.heads,comparison.attempts,comparison.producer.pairs,
            publication.common.signing.control)
        before={table.name:list(connection.execute(select(table))) for table in preserved}
        old_parent=dict(connection.execute(text('SELECT * FROM console_source_series_parents')).mappings().one())
    statements=[]
    def record(_c,_cu,sql,*_a):statements.append(' '.join(sql.lower().split()))
    event.listen(engine,'before_cursor_execute',record)
    try:
        assert migrate(engine,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
        with engine.connect() as connection:first=dict(connection.execute(select(comparison.tracking)).mappings().one())
        assert migrate(engine,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
    finally:event.remove(engine,'before_cursor_execute',record)
    with engine.connect() as connection:
        assert list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions WHERE version<90 ORDER BY version')))==history
        for table in preserved:assert list(connection.execute(select(table)))==before[table.name]
        parent=dict(connection.execute(text('SELECT * FROM console_source_series_parents')).mappings().one())
        assert {key:parent[key] for key in old_parent}==old_parent
        assert all(parent[name] is None for name in publication.FIELDS)
        assert dict(connection.execute(select(comparison.tracking)).mappings().one())==first
        assert bool(comparison.ready(connection)) is not future_tracking
        if future_tracking:
            assert first==tracking_before
            assert all(state is None for *_,state in comparison._states(connection))
        else:
            assert first['generation']!=tracking_before['generation'] and first['protocol']==1
            assert all(state=='O' for *_,state in comparison._states(connection))
        if backend=='postgres':
            legacy=connection.scalar(text("SELECT count(*) FROM pg_trigger WHERE NOT tgisinternal AND tgname IN "
                "('console_series_validation_policy_v1','console_series_validation_parents_v1')"))
        else:
            legacy=connection.scalar(text("SELECT count(*) FROM sqlite_master WHERE type='trigger' AND "
                "name IN ('console_series_validation_policy_v1_insert','console_series_validation_policy_v1_update',"
                "'console_series_validation_policy_v1_delete','console_series_validation_parents_v1_insert',"
                "'console_series_validation_parents_v1_update','console_series_validation_parents_v1_delete')"))
        assert legacy==(2 if backend=='postgres' else 6)*int(future_tracking)
        with pytest.raises(rm.ProjectionUnavailable):publication.read_parent(connection,rm.state(connection),1,24)
    assert not any(re.search(r'\b(?:from|join|update)\s+(?:objects|sources|waves|events|transfer_queue_items|transfer_lane_segments|transfer_lane_measurements)\b',sql)
        or sql.startswith(('insert into console_source_series_subscriptions','update console_source_series_parents',
            'insert into console_source_series_validation_heads','insert into console_source_series_validation_attempts',
            'insert into console_read_changes','update console_read_control')) for sql in statements)
    assert not any(sql.startswith(('create trigger ','create or replace function '))
        and not _series_validation_ddl_allowed(sql) for sql in statements)
