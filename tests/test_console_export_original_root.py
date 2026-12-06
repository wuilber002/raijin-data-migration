"""Export revisions share Root's actual SELECT/apply, not a later lookup."""
import json

import pytest
from sqlalchemy import event,inspect,select,update

from app import main,console_read_models as rm,console_export_original_versions as versions
from app import console_export_inputs as inputs
from test_console_export_native_root import root,fixture,pricing_postgres
from test_console_export_original_versions import unit,prepare,stamp


def apply_inbox(engine):
    """Only the domain-inbox/apply contract, not every timed panel job.

    READY tasks can intentionally keep future panel clocks scheduled; those
    unrelated clocks are not a prerequisite for inspecting the applied row.
    """
    for _ in range(20):
        result=rm.consume(engine,batch_size=64,budget_seconds=10)
        with engine.connect() as connection:
            pending=connection.execute(select(rm.changes.c.entity_id).limit(1)).first()
        if result['state']=='SHADOW' and not pending:return
    pytest.fail('Domain inbox did not apply: '+str(result))


def seeds(root):
    engine,factory,project_id,source_id=root
    with factory.begin() as session:
        prefix=main.SourcePrefix(source_id=source_id,prefix='prefix/')
        run=main.DynamicPipelineRun(source_id=source_id)
        wave=main.Wave(source_id=source_id,name='wave',max_bytes=1024,restore_days=7,restore_tier='BULK')
        session.add_all([prefix,run,wave]);session.flush()
        task=main.Task(wave_id=wave.id,kind='TRANSFER_CONTINUOUS',error='old error')
        ev=main.Event(source_id=source_id,wave_id=wave.id,kind='TEST',message='old message')
        recovery=main.WaveRecoverySnapshot(wave_id=wave.id,successor_run_id=run.id,
            report_json='{}',objects_json='[]',manifest_csv='old manifest')
        session.add_all([task,ev,recovery]);session.flush()
        obj=session.scalar(select(main.ObjectRecord).where(main.ObjectRecord.source_id==source_id)
            .order_by(main.ObjectRecord.id).limit(1))
        obj.wave_id=wave.id
        return dict(objects=obj.id,sources=source_id,source_prefixes=prefix.id,
            migration_projects=project_id,waves=wave.id,tasks=task.id,events=ev.id,
            wave_recovery_snapshots=wave.id)


def payloads(engine,identities):
    with rm.projection_transaction(engine) as connection:
        return rm._payloads(connection,[dict(entity_type=kind,entity_id=identity)
            for kind,identity in identities.items()])


def applied(engine,kind,identity):
    with engine.connect() as connection:
        return json.loads(connection.scalar(select(rm.ledger.c.payload_json).where(
            rm.ledger.c.tenant_id==rm.state(connection)['tenant_id'],
            rm.ledger.c.entity_type==kind,rm.ledger.c.entity_id==identity)))


def test_default_root_has_no_export_metadata_hooks_or_stamps_and_does_not_install_them(root):
    engine,_factory,project_id,source_id=root
    before=payloads(engine,dict(sources=source_id,migration_projects=project_id))
    assert all(versions.APPLIED_KEY not in value for value in before.values())
    with engine.connect() as connection:
        assert not inspect(connection).has_table(versions.control.name)
        assert not inspect(connection).has_table(versions.epochs.name)


def test_all_eight_kinds_select_matching_stamps_without_copying_full_texts(root):
    engine,_factory,_project,_source=root;identities=seeds(root)
    with engine.begin() as connection:versions.install_metadata(connection)
    prepare(engine)
    before=payloads(engine,identities)
    edits=dict(objects=dict(tags_json='large tags '*10000,metadata_json='large metadata '*10000),
        sources=dict(name='renamed source'),source_prefixes=dict(prefix='new-prefix/'),
        migration_projects=dict(name='renamed project'),waves=dict(name='renamed wave'),
        tasks=dict(error='large error '*10000),events=dict(message='large message '*10000),
        wave_recovery_snapshots=dict(manifest_csv='large manifest '*10000))
    for kind,fields in edits.items():
        table=main.Base.metadata.tables[kind]
        with engine.begin() as connection:
            connection.execute(update(table).where(table.c[versions.PK[kind]]==identities[kind]).values(**fields))
            assert connection.execute(select(rm.changes.c.entity_id).where(
                rm.changes.c.entity_type==kind,rm.changes.c.entity_id==identities[kind])).first()
    sql=[]
    def observe(_c,_cur,query,*_a):sql.append(' '.join(query.lower().split()))
    event.listen(engine,'before_cursor_execute',observe)
    try:after=payloads(engine,identities)
    finally:event.remove(engine,'before_cursor_execute',observe)
    for kind,identity in identities.items():
        old=before[(kind,identity)][versions.APPLIED_KEY];new=after[(kind,identity)][versions.APPLIED_KEY]
        assert new==stamp(engine,kind,identity) and old['tracking']==new['tracking']
        assert old['revision']!=new['revision'] and new['revision']!=versions.ZERO
        assert len(json.dumps(new))<300
    native=[query for query in sql if 'as export_original_revision from ' in query]
    assert len(native)==len(identities)
    assert all('console_export_original_epochs' in query and 'identity_id=' in query for query in native)
    assert not any(body[:20000] in json.dumps(list(after.values()),default=str) for fields in edits.values()
        for body in fields.values() if len(body)>20000)


def test_metadata_only_writes_use_existing_outbox_and_change_applied_stamp_without_changing_totals(root):
    engine,_factory,_project,_source=root;identities=seeds(root);identity=identities['objects']
    apply_inbox(engine)
    assert versions.APPLIED_KEY not in applied(engine,'objects',identity)
    with engine.begin() as connection:versions.install_metadata(connection)
    prepare(engine,('objects','tasks'))
    assert versions.APPLIED_KEY not in applied(engine,'objects',identity)  # No fake backfill.
    with engine.begin() as connection:
        connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.id==identity).values(tags_json='{"old":1}'))
        connection.execute(update(main.Task).where(main.Task.id==identities['tasks']).values(error='first'))
    apply_inbox(engine)
    before=applied(engine,'objects',identity);task_before=applied(engine,'tasks',identities['tasks'])
    with engine.begin() as connection:
        connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.id==identity).values(tags_json='{"new":2}'))
        connection.execute(update(main.Task).where(main.Task.id==identities['tasks']).values(error='second'))
    apply_inbox(engine)
    after=applied(engine,'objects',identity);task_after=applied(engine,'tasks',identities['tasks'])
    assert after[versions.APPLIED_KEY]==stamp(engine,'objects',identity)
    assert before[versions.APPLIED_KEY]!=after[versions.APPLIED_KEY]
    assert {key:value for key,value in before.items() if key!=versions.APPLIED_KEY}=={
        key:value for key,value in after.items() if key!=versions.APPLIED_KEY}
    assert rm._contributions('objects',before)==rm._contributions('objects',after)
    assert task_before[versions.APPLIED_KEY]!=task_after[versions.APPLIED_KEY]
    assert '"second"' not in json.dumps(task_after)  # Ledger keeps digest, not full error.


def test_concurrent_edit_after_native_select_cannot_attach_new_stamp_to_old_numeric_row(root,monkeypatch):
    engine,_factory,_project,_source=root
    with engine.begin() as connection:versions.install_metadata(connection)
    prepare(engine,('objects',))
    with engine.connect() as connection:identity=connection.scalar(select(main.ObjectRecord.id).order_by(main.ObjectRecord.id).limit(1))
    expected=stamp(engine,'objects',identity);original=versions.root_packet
    def race(kind,row):
        if kind=='objects':
            statement=update(main.ObjectRecord).where(main.ObjectRecord.id==identity).values(size_bytes=98765,tags_json='changed')
            if engine.dialect.name=='postgresql':
                with engine.begin() as producer:producer.execute(statement)
            else:active.execute(statement)
        return original(kind,row)
    monkeypatch.setattr(versions,'root_packet',race)
    with rm.projection_transaction(engine) as active:
        result=rm._payloads(active,[dict(entity_type='objects',entity_id=identity)])
    row=result[('objects',identity)]
    assert row['b']!=98765 and row[versions.APPLIED_KEY]==expected
    assert stamp(engine,'objects',identity)!=expected


def test_damaged_guard_removes_stamp_on_next_apply_but_does_not_repair_or_stop_numeric_consolidation(root):
    engine,_factory,_project,_source=root
    with engine.begin() as connection:versions.install_metadata(connection)
    prepare(engine,('objects',))
    with engine.begin() as connection:
        identity=connection.scalar(select(main.ObjectRecord.id).order_by(main.ObjectRecord.id).limit(1))
        connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.id==identity).values(tags_json='valid'))
    apply_inbox(engine)
    assert versions.APPLIED_KEY in applied(engine,'objects',identity)
    with engine.begin() as connection:
        name=versions.PREFIX+'objects_update'
        connection.exec_driver_sql('ALTER TABLE objects DISABLE TRIGGER '+name if engine.dialect.name=='postgresql' else 'DROP TRIGGER '+name)
        connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.id==identity).values(size_bytes=4321,tags_json='not tracked'))
    apply_inbox(engine)
    after=applied(engine,'objects',identity)
    assert after['b']==4321 and versions.APPLIED_KEY not in after
    with engine.connect() as connection:assert not versions.ready(connection,kinds=('objects',))


def test_rollback_retains_original_stamp_outbox_and_applied_packet(root):
    engine,_factory,_project,_source=root
    with engine.begin() as connection:versions.install_metadata(connection)
    prepare(engine,('objects',))
    with engine.begin() as connection:
        identity=connection.scalar(select(main.ObjectRecord.id).order_by(main.ObjectRecord.id).limit(1))
        connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.id==identity).values(tags_json='before'))
    apply_inbox(engine);before=applied(engine,'objects',identity);expected=stamp(engine,'objects',identity)
    with engine.connect() as connection:
        transaction=connection.begin()
        connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.id==identity).values(tags_json='rolled back'))
        transaction.rollback()
    assert stamp(engine,'objects',identity)==expected and applied(engine,'objects',identity)==before
    with engine.connect() as connection:
        assert not connection.execute(select(rm.changes).where(rm.changes.c.entity_type=='objects',rm.changes.c.entity_id==identity)).first()


def test_paid_applied_lookup_keeps_unprepared_and_missing_explicit_and_replay_uses_root(root):
    engine,_factory,_project,_source=root
    with engine.begin() as connection:
        versions.install_metadata(connection)
        identity=connection.scalar(select(main.ObjectRecord.id).order_by(main.ObjectRecord.id).limit(1))
    prepare(engine,('objects',))
    with unit(engine) as (connection,budget):
        current=rm.state(connection)
        before=versions.read_applied(connection,current,'objects',[identity,999999],budget)
        assert before['stamps']=={identity:None} and before['missing_ids']==[999999]
        assert not connection.execute(select(rm.changes).where(rm.changes.c.entity_type=='objects')).first()
        receipt=versions.request_applied_refresh(connection,current,'objects',[identity],budget)
        assert receipt['queued']==1 and receipt['root_namespace']==current['tenant_id']
    apply_inbox(engine)
    queries=[]
    def observe(_c,_cur,sql,*_a):queries.append(' '.join(sql.lower().split()))
    event.listen(engine,'before_cursor_execute',observe)
    try:
        with unit(engine) as (connection,budget):
            current=rm.state(connection)
            result=versions.read_applied(connection,current,'objects',[identity],budget)
            assert result['root_version']==current['version'] and result['root_generation']==current['generation']
            assert not connection.execute(select(rm.changes).where(rm.changes.c.entity_type=='objects')).first()
    finally:event.remove(engine,'before_cursor_execute',observe)
    assert result['stamps'][identity]==stamp(engine,'objects',identity)
    assert not any('from objects ' in query or 'update objects ' in query for query in queries)
    assert not any('count(' in query or 'sum(' in query or ' offset ' in query for query in queries)


def test_applied_lookup_refuses_stale_root_and_byte_budget_before_ledger_query(root):
    engine,_factory,_project,_source=root
    with engine.begin() as connection:versions.install_metadata(connection)
    prepare(engine,('objects',))
    with unit(engine) as (connection,budget):
        current=rm.state(connection)
        with pytest.raises(inputs.Deferred,match='POINT_CHANGED'):
            versions.read_applied(connection,dict(current,version=current['version']+1),'objects',[1],budget)
    queries=[]
    def observe(_c,_cur,sql,*_a):queries.append(sql.lower())
    event.listen(engine,'before_cursor_execute',observe)
    try:
        with unit(engine,bytes=versions.VERIFY_BYTES) as (connection,budget),pytest.raises(inputs.Deferred):
            versions.read_applied(connection,rm.state(connection),'objects',[1],budget)
    finally:event.remove(engine,'before_cursor_execute',observe)
    assert not any('from '+rm.ledger.name in query for query in queries)


def test_replay_coalesces_without_losing_existing_scope_metadata_and_rolls_back_with_caller(root):
    engine,_factory,_project,source_id=root
    with engine.begin() as connection:versions.install_metadata(connection)
    prepare(engine,('objects',))
    with unit(engine) as (connection,budget):
        current=rm.state(connection);identity=connection.scalar(select(main.ObjectRecord.id).order_by(main.ObjectRecord.id).limit(1))
        connection.execute(rm.changes.insert().values(tenant_id=current['tenant_id'],entity_type='objects',entity_id=identity,
            bootstrap=True,queued_at=rm.now(),changed_at=rm.now(),source_id=source_id,previous_source_id=77))
        before=dict(connection.execute(select(rm.changes).where(rm.changes.c.entity_type=='objects',rm.changes.c.entity_id==identity)).mappings().one())
        versions.request_applied_refresh(connection,current,'objects',[identity],budget)
        after=dict(connection.execute(select(rm.changes).where(rm.changes.c.entity_type=='objects',rm.changes.c.entity_id==identity)).mappings().one())
        assert {key:value for key,value in before.items() if key!='changed_at'}=={
            key:value for key,value in after.items() if key!='changed_at'}
    with pytest.raises(RuntimeError,match='abort replay'):
        with unit(engine) as (connection,budget):
            versions.request_applied_refresh(connection,rm.state(connection),'objects',[999999],budget)
            raise RuntimeError('abort replay')
    with engine.connect() as connection:
        assert not connection.execute(select(rm.changes).where(rm.changes.c.entity_type=='objects',rm.changes.c.entity_id==999999)).first()


def test_optional_export_schema_damage_does_not_break_actual_numeric_root_apply(root):
    engine,_factory,_project,_source=root
    with engine.begin() as connection:versions.install_metadata(connection)
    prepare(engine,('objects',))
    with engine.begin() as connection:
        identity=connection.scalar(select(main.ObjectRecord.id).order_by(main.ObjectRecord.id).limit(1))
        connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.id==identity).values(tags_json='valid'))
    apply_inbox(engine)
    assert versions.APPLIED_KEY in applied(engine,'objects',identity)
    with engine.begin() as connection:
        connection.exec_driver_sql('ALTER TABLE console_export_original_control RENAME COLUMN tracking TO unavailable_tracking')
        connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.id==identity).values(size_bytes=5432))
    apply_inbox(engine)
    after=applied(engine,'objects',identity)
    assert after['b']==5432 and versions.APPLIED_KEY not in after
    with engine.connect() as connection:assert rm.state(connection)['last_error_code'] is None


def test_prepared_original_stamps_coexist_with_native_report_cow_during_continuous_writes(root,tmp_path,monkeypatch):
    from test_console_export_native_root import (
        test_actual_root_starts_at_quiet_boundary_and_copies_before_flush_during_continuous_changes as report_scenario)
    engine,_factory,_project,_source=root
    with engine.begin() as connection:versions.install_metadata(connection)
    prepare(engine)
    # Exercise the same complete output/point/quota scenario, now with the
    # optional original stamps present in every affected applied packet.
    report_scenario(root,tmp_path,monkeypatch)
