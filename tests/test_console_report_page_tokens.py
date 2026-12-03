"""Attempt-specific, rollback-safe pagination revisions; no domain scan/cloud."""

import base64
import json

import pytest
from sqlalchemy import delete,event,insert,select,text,update

from app import console_read_models as rm,console_batch_reasons as reasons
from app import console_report_page_tokens as tokens,console_generation_cleanup as cleanup
from app import console_generation_rebuild as rebuild,production_migrations as migrations,main
from test_restored_transfer_priority import session
from test_console_batch_validation import pair,seed
from test_console_batch_driver import isolated_database_advisory_key

POSITION=(-1,'Denied',1,'a'*64)
STAMP=dict(v=1,attempt=1,tenant='tenant',generation='a'*32,tracking='b'*32,epoch=None)
KEY='d'*64


def stamp(pair,attempt=1):
    with pair.engine.connect() as connection:return tokens.fingerprint(connection,rm.state(connection),attempt)


def test_real_attempt_changes_invalidate_only_that_attempt_not_copy_progress_or_other_owners(pair):
    seed(pair,amount=2)
    before=stamp(pair)
    cursor=tokens.encode(before,POSITION,key=KEY)
    with pair.engine.begin() as connection:
        connection.execute(update(rm.control).values(version=rm.control.c.version+1000))
        connection.execute(update(rm.cells).where(rm.cells.c.scope_id==2).values(metrics_json='{"objects":2,"unexpected_failed":2}'))
        connection.execute(update(reasons.groups).where(reasons.groups.c.tenant_id==pair.right).values(samples_json='["other-namespace"]'))
    assert stamp(pair)==before and tokens.resume(cursor,stamp(pair),key=KEY)==POSITION
    with pair.engine.begin() as connection:
        connection.execute(update(reasons.groups).where(reasons.groups.c.tenant_id==pair.left,
            reasons.groups.c.attempt_id==1).values(samples_json='["corrected"]'))
    with pytest.raises(tokens.PageChanged):tokens.resume(cursor,stamp(pair),key=KEY)


@pytest.mark.parametrize('operation',['counts','samples','delete','move'])
def test_changed_rows_rotate_tokens_but_unchanged_upserts_and_rollback_do_not(pair,operation):
    seed(pair,amount=1)
    before=stamp(pair)
    with pair.engine.begin() as connection:
        connection.execute(update(reasons.groups).values(samples_json='["sample"]'))
    assert stamp(pair)==before
    with pytest.raises(RuntimeError,match='crash'):
        with pair.engine.begin() as connection:
            if operation=='counts':connection.execute(update(rm.cells).values(metrics_json='{"objects":2,"unexpected_failed":2}'))
            elif operation=='samples':connection.execute(update(reasons.groups).values(samples_json='["changed"]'))
            elif operation=='delete':connection.execute(delete(reasons.groups))
            else:connection.execute(update(reasons.groups).values(attempt_id=3))
            assert tokens.fingerprint(connection,rm.state(connection),1)!=before
            raise RuntimeError('crash')
    assert stamp(pair)==before


def test_missing_trigger_closes_reads_and_repair_invalidates_pre_gap_cursors_without_rescan(pair):
    seed(pair,amount=1)
    before=stamp(pair)
    with pair.engine.begin() as connection:
        if connection.dialect.name=='postgresql':
            connection.execute(text('DROP TRIGGER console_report_page_revision_reasons ON console_batch_reason_groups'))
        else:connection.execute(text('DROP TRIGGER console_report_page_revision_reasons_update'))
        connection.execute(update(reasons.groups).values(samples_json='["gap"]'))
        assert not tokens.ready(connection)
    with pytest.raises(rm.ProjectionUnavailable):stamp(pair)
    statements=[]
    def record(_c,_cu,sql,*_):statements.append(' '.join(sql.lower().split()))
    event.listen(pair.engine,'before_cursor_execute',record)
    try:
        with pair.engine.begin() as connection:tokens.install(connection)
    finally:event.remove(pair.engine,'before_cursor_execute',record)
    after=stamp(pair)
    assert after['tracking']!=before['tracking']
    with pytest.raises(tokens.PageChanged):tokens.resume(tokens.encode(before,POSITION,key=KEY),after,key=KEY)
    with pair.engine.begin() as connection:tokens.install(connection)
    assert stamp(pair)==after
    assert not any(' from '+name in sql or ' join '+name in sql for sql in statements
        for name in ('objects','restore_object_results','console_read_cells','console_batch_reason_groups'))


@pytest.mark.parametrize('change',[dict(attempt=2),dict(tenant='other'),dict(generation='c'*32),
    dict(tracking='c'*32),dict(epoch='c'*32)])
def test_cursor_cannot_cross_attempt_namespace_generation_or_revision(change):
    with pytest.raises(tokens.PageChanged):tokens.resume(tokens.encode(STAMP,POSITION,key=KEY),STAMP|change,key=KEY)


@pytest.mark.parametrize('token',['','!', 'a'*(tokens.MAX_TOKEN+1),'a',
    base64.urlsafe_b64encode(b'[]').decode().rstrip('='),
    base64.urlsafe_b64encode(b'{"v":1,"v":1}').decode().rstrip('=')])
def test_malformed_and_oversized_cursors_are_rejected_without_database_access(token):
    with pytest.raises(ValueError):tokens.resume(token,STAMP,key=KEY)


def test_unicode_order_key_remains_inside_bounded_token_without_samples_or_provider_bodies():
    position=(-1,'😀'*128,2,'b'*64)
    token=tokens.encode(STAMP,position,key=KEY)
    assert len(token)<=tokens.MAX_TOKEN and tokens.resume(token,STAMP,key=KEY)==position
    payload=token.split('.')[0]
    decoded=json.loads(base64.urlsafe_b64decode(payload+'='*((-len(payload))%4)))
    assert set(decoded)=={*STAMP,'after'}


def test_client_cannot_forge_a_new_scope_or_position_from_a_visible_token():
    token=tokens.encode(STAMP,POSITION,key=KEY)
    payload,signature=token.split('.')
    value=json.loads(base64.urlsafe_b64decode(payload+'='*((-len(payload))%4)))
    value['attempt']=2
    payload=base64.urlsafe_b64encode(json.dumps(value).encode()).decode().rstrip('=')
    with pytest.raises(ValueError,match='signature'):tokens.resume(payload+'.'+signature,STAMP|dict(attempt=2),key=KEY)
    with pytest.raises(ValueError,match='signature'):tokens.resume(token,STAMP,key='e'*64)


def test_signed_duplicate_fields_are_rejected_before_using_a_continuation_position():
    payload=base64.urlsafe_b64encode(b'{"v":1,"v":1}').decode().rstrip('=')
    token=payload+'.'+tokens._sign(payload,KEY)
    with pytest.raises(ValueError,match='payload'):tokens.resume(token,STAMP,key=KEY)


def test_cleanup_deletes_epochs_after_source_rows_so_delete_triggers_cannot_resurrect_them(pair):
    seed(pair,amount=5)
    active=stamp(pair)
    cleanup.cancel(pair.engine,pair.job['execution_id'])
    for _ in range(200):
        with pair.engine.begin() as connection:
            assert rm._lock(connection)
            assert 0<cleanup.advance(connection,rm.state(connection),rebuild.current(connection),3)<=3
            if rebuild.current(connection)['state']=='CANCELLED':break
    else:pytest.fail('Epoch cleanup failed to finish')
    with pair.engine.connect() as connection:
        assert not connection.execute(select(tokens.epochs).where(tokens.epochs.c.tenant_id==pair.right)).first()
        assert tokens.ready(connection)
    assert stamp(pair)==active


def test_schema54_installs_empty_epochs_without_rewriting_history_or_enabling_batch(pair):
    migrations.migrate(pair.engine,main.Base.metadata)
    seed(pair,amount=1)
    with pair.engine.begin() as connection:
        for family,table,_ in tokens.SOURCES:
            if connection.dialect.name=='postgresql':connection.execute(text('DROP TRIGGER console_report_page_revision_'+family+' ON '+table))
            else:
                for operation in ('insert','update','delete'):connection.execute(text('DROP TRIGGER console_report_page_revision_'+family+'_'+operation))
        for table in reversed(tokens.metadata.sorted_tables):table.drop(connection)
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=54'))
        before={table.name:list(connection.execute(select(table))) for table in (rm.control,rm.cells,reasons.groups,rm.ledger,rebuild.jobs)}
    statements=[]
    def record(_c,_cu,sql,*_):statements.append(' '.join(sql.lower().split()))
    event.listen(pair.engine,'before_cursor_execute',record)
    try:
        assert migrations.migrate(pair.engine,main.Base.metadata)==migrations.PRODUCTION_SCHEMA_VERSION
        first=stamp(pair)
        assert migrations.migrate(pair.engine,main.Base.metadata)==migrations.PRODUCTION_SCHEMA_VERSION
    finally:event.remove(pair.engine,'before_cursor_execute',record)
    assert stamp(pair)==first
    with pair.engine.connect() as connection:
        for table in (rm.control,rm.cells,reasons.groups,rm.ledger,rebuild.jobs):assert list(connection.execute(select(table)))==before[table.name]
        assert not connection.execute(select(tokens.epochs)).first() and tokens.ready(connection)
    assert not any(' from '+name in sql or ' join '+name in sql for sql in statements
        for name in ('objects','restore_object_results','restore_attempts','waves'))


def test_frozen_v11_cleanup_cursor_upgrade_preserves_known_tail_identity(pair):
    assert cleanup.V11_TABLE_CONTRACT=='f427907cd13400a06b42960ee286ce64961b84751058917057d9f5b7f7215fb4'
    with pair.engine.begin() as connection:
        at=rm.now()
        connection.execute(insert(cleanup.checkpoints),dict(execution_id=pair.job['execution_id'],namespace=pair.right,
            purpose='CANCEL',state='WORKING',table_index=len(cleanup.NAMESPACE_TABLES_V11),cursor_json='[7]',
            table_contract=cleanup.V11_TABLE_CONTRACT,not_before=at,created_at=at,updated_at=at))
        cleanup.migrate_v11_checkpoints(connection)
        row=connection.execute(select(cleanup.checkpoints)).mappings().one()
        assert row['table_contract']==cleanup.V12_TABLE_CONTRACT
        assert row['table_index']==len(cleanup.NAMESPACE_TABLES_V12) and row['cursor_json']=='[7]'


@pytest.mark.parametrize('offset,cursor,state,translate',[(0,'[]','DONE',False),(0,'[]','FUTURE',False),
    (4,'[]','WORKING',False),(2,'[7]','WORKING',False),(3,'[7]','WORKING',False),
    (2,'[]','WORKING',True),(3,'[]','PENDING',True)])
def test_v11_cleanup_upgrade_does_not_reinterpret_unknown_or_finished_cursors(pair,offset,cursor,state,translate):
    with pair.engine.begin() as connection:
        at=rm.now()
        old=len(cleanup.NAMESPACE_TABLES_V11)+offset
        connection.execute(insert(cleanup.checkpoints),dict(execution_id=pair.job['execution_id'],namespace=pair.right,
            purpose='CANCEL',state=state,table_index=old,cursor_json=cursor,table_contract=cleanup.V11_TABLE_CONTRACT,
            not_before=at,created_at=at,updated_at=at))
        cleanup.migrate_v11_checkpoints(connection)
        row=dict(connection.execute(select(cleanup.checkpoints)).mappings().one())
        assert row['table_contract']==(cleanup.V12_TABLE_CONTRACT if translate else cleanup.V11_TABLE_CONTRACT)
        assert row['table_index']==old+(1 if translate else 0) and row['cursor_json']==cursor
        cleanup.migrate_v11_checkpoints(connection)
        assert dict(connection.execute(select(cleanup.checkpoints)).mappings().one())==row


def test_future_tracking_protocol_is_not_silently_downgraded(pair):
    with pair.engine.begin() as connection:connection.execute(update(tokens.control).values(protocol=999))
    with pair.engine.connect() as connection:
        assert not tokens.ready(connection)
        assert tokens.install(connection) is False
        assert connection.scalar(select(tokens.control.c.protocol))==999
    with pair.engine.begin() as connection:
        # Bootstrap/reinstall of unrelated panels remains available.
        rm.install(connection)
        assert connection.scalar(select(tokens.control.c.protocol))==999 and not tokens.ready(connection)


def test_administrative_diagnostics_are_readonly_and_never_return_the_signing_key(pair):
    with pair.engine.connect() as connection:secret=tokens.signing_key(connection)
    statements=[]
    def record(_c,_cu,sql,*_):statements.append(' '.join(sql.lower().split()))
    event.listen(pair.engine,'before_cursor_execute',record)
    try:
        with pair.engine.connect() as connection:status=rm.status_report(connection)['report_pagination']
    finally:event.remove(pair.engine,'before_cursor_execute',record)
    assert status['installed'] and status['ready'] and status['protocol']==tokens.VERSION
    assert set(status)=={'installed','ready','protocol','generation'} and secret not in rm.dumps(status)
    assert not any(sql.startswith(('insert ','update ','delete ','create ')) or 'count(' in sql for sql in statements)


def test_disabled_tracking_is_not_reenabled_by_install_and_reads_stay_closed(pair):
    if pair.engine.dialect.name!='postgresql':pytest.skip('PostgreSQL disabled trigger state')
    with pair.engine.begin() as connection:
        connection.execute(text('ALTER TABLE console_batch_reason_groups DISABLE TRIGGER console_report_page_revision_reasons'))
        tokens.install(connection)
        assert not tokens.ready(connection)
        assert connection.scalar(text("SELECT tgenabled FROM pg_trigger WHERE tgrelid='console_batch_reason_groups'::regclass "
            "AND tgname='console_report_page_revision_reasons'"))=='D'


def test_epoch_lookups_use_bounded_primary_key_seeks_with_large_history(pair):
    if pair.engine.dialect.name!='postgresql':pytest.skip('PostgreSQL natural READ ONLY plans')
    seed(pair,amount=1)
    with pair.engine.begin() as connection:
        connection.execute(insert(tokens.epochs),[dict(tenant_id=pair.left,attempt_id=i,epoch='a'*32) for i in range(100,20100)])
        connection.execute(text('ANALYZE console_batch_page_epochs'))
    queries=[]
    def record(_c,_cu,sql,params,*_):
        if 'from console_batch_page_epochs ' in ' '.join(sql.lower().split()):queries.append((sql,params))
    with pair.engine.begin() as connection:
        connection.execute(text('SET TRANSACTION READ ONLY'))
        event.listen(connection,'before_cursor_execute',record)
        try:
            assert tokens.fingerprint(connection,rm.state(connection),1)['epoch']
            assert tokens.fingerprint(connection,rm.state(connection),99999)['epoch'] is None
        finally:event.remove(connection,'before_cursor_execute',record)
        assert len(queries)==2
        for sql,params in queries:
            plan=connection.exec_driver_sql('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) '+sql,params).scalar()[0]['Plan']
            assert plan['Node Type'] in {'Index Scan','Index Only Scan'} and plan['Actual Rows']<=1
            assert plan.get('Rows Removed by Filter',0)==0
            assert plan.get('Shared Hit Blocks',0)+plan.get('Shared Read Blocks',0)<20
