"""Generation-bound samples are published once, not counted by browsers."""

import hashlib
import json

import pytest
from sqlalchemy import delete, event, insert, select, text, update

from app import main, console_read_models as rm, console_read_panels as panels
from app import console_report_vectors as vectors, console_report_object_sample as samples
from test_console_report_vectors import model, finish, unit, read
from test_console_cost_adapter import cost_model, AT
from test_cost_pricing_reads_postgres import pricing_postgres
from test_console_read_models import settle


@pytest.fixture
def projected(model):
    vectors.configure_producer(model, enabled=True)
    finish(model, 2)
    return model


def sample(engine, wave=1):
    with engine.begin() as connection, panels.building(connection, rm.state(connection)['tenant_id']) as view:
        value = vectors.read(connection, rm.state(connection), 'wave', wave)
        return samples.compose(view, wave, dict(objects=value['values']['objects'], quantitative_generation=value['generation'],
            quantitative_version=value['version']))


def test_sample_preserves_applied_fields_with_explicit_bounded_id_order(projected):
    result = sample(projected)
    assert result['reference'] == 'APPLIED_REPORT_SAMPLE' and result['order'] == 'OBJECT_ID_ASC'
    assert result['limit'] == 20 and result['offset'] == 0
    with projected.connect() as connection:
        expected = [dict(row) for row in connection.execute(select(main.ObjectRecord.id,
            main.ObjectRecord.object_key.label('key'), main.ObjectRecord.size_bytes,
            main.ObjectRecord.state, main.ObjectRecord.etag, main.ObjectRecord.storage_class)
            .where(main.ObjectRecord.wave_id == 1).order_by(main.ObjectRecord.id).limit(20)).mappings()]
        current = rm.state(connection)
        members = list(connection.execute(select(vectors.members.c.object_id, vectors.members.c.wave_id).where(
            vectors.members.c.tenant_id == current['tenant_id'], vectors.members.c.generation == read(projected)['generation'])
            .order_by(vectors.members.c.object_id)))
    assert result['items'] == expected and result['total'] == len(expected)
    assert members == [(1, 1), (2, 1), (3, 1), (4, 2), (5, 2), (8, 2)]
    assert sample(projected, 3)['items'] == []
    assert set(vectors.members.c.keys()) == {'tenant_id', 'generation', 'object_id', 'wave_id'}


def test_sample_is_readonly_and_point_reads_only_selected_ids(projected):
    statements = []
    with projected.begin() as connection:
        if connection.dialect.name == 'postgresql': connection.execute(text('SET TRANSACTION READ ONLY'))
        def capture(_c, _cu, sql, *_): statements.append(' '.join(sql.lower().split()))
        event.listen(connection, 'before_cursor_execute', capture)
        try:
            with panels.building(connection, rm.state(connection)['tenant_id']) as view:
                value = vectors.read(connection, rm.state(connection), 'wave', 1)
                result = samples.compose(view, 1, dict(objects=value['values']['objects'], quantitative_generation=value['generation'],
                    quantitative_version=value['version']))
        finally: event.remove(connection, 'before_cursor_execute', capture)
    assert result['items'] and all(sql.startswith('select ') for sql in statements)
    assert not any(token in sql for sql in statements for token in ('count(', 'sum(', 'group by'))
    # SQLite emits OFFSET 0 for a plain fixed LIMIT; there is no business OFFSET.
    members = [sql for sql in statements if ' from console_report_vector_members ' in sql]
    points = [sql for sql in statements if ' from objects ' in sql]
    assert len(members) == len(points) == 1 and 'limit ' in members[0]
    assert 'where objects.id =' in points[0] and 'objects.wave_id =' in points[0] and 'substr(' in points[0]
    assert 'order by' not in points[0] and ' offset ' not in points[0]
    assert 'multipart_upload_id' not in points[0] and 'objects.state' not in points[0]


def test_changed_names_do_not_mix_revisions_but_states_stay_applied_until_root_advances(projected):
    old = sample(projected)['items'][0]
    with projected.begin() as connection:
        connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.id == old['id']).values(state='FAILED'))
    assert sample(projected)['items'][0]['state'] == old['state']
    statements = []
    def capture(_c, _cu, sql, *_): statements.append(' '.join(sql.lower().split()))
    event.listen(projected, 'before_cursor_execute', capture)
    try: settle(projected)
    finally: event.remove(projected, 'before_cursor_execute', capture)
    assert not any(sql.startswith(('insert into console_report_vector_members ', 'delete from console_report_vector_members ',
        'update console_report_vector_members ')) for sql in statements)
    assert sample(projected)['items'][0]['state'] == 'FAILED'
    with projected.begin() as connection:
        connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.id == old['id']).values(object_key='new-name'))
    with pytest.raises(rm.ProjectionUnavailable, match='mesma revisão'): sample(projected)
    settle(projected)
    assert sample(projected)['items'][0]['key'] == 'new-name'


def test_wave_move_and_delete_replace_membership_atomically_with_quantities(projected):
    with projected.connect() as connection:
        before = {table.name: list(connection.execute(select(table))) for table in (vectors.members, vectors.cells, vectors.heads)}
        old_packets = {(kind, identity): raw for kind, identity, raw in connection.execute(select(
            rm.ledger.c.entity_type, rm.ledger.c.entity_id, rm.ledger.c.payload_json).where(
                rm.ledger.c.entity_type == 'objects', rm.ledger.c.entity_id.in_((1, 2))))}
    with projected.begin() as connection:
        connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.id == 1).values(wave_id=2))
        connection.execute(delete(main.ObjectRecord).where(main.ObjectRecord.id == 2))
    with pytest.raises(rm.ProjectionUnavailable): sample(projected)
    with pytest.raises(RuntimeError, match='crash'):
        with projected.begin() as connection:
            after = rm._payloads(connection, [dict(entity_type='objects', entity_id=i) for i in (1, 2)])
            after[('objects', 2)] = None
            vectors.sync(connection, rm.state(connection), after, old_packets, AT)
            raise RuntimeError('crash after membership and numeric replacement')
    with projected.connect() as connection:
        for table in (vectors.members, vectors.cells, vectors.heads): assert list(connection.execute(select(table))) == before[table.name]
        assert connection.execute(select(rm.changes).where(rm.changes.c.entity_type == 'objects', rm.changes.c.entity_id == 1)).first()
    settle(projected)
    assert [row['id'] for row in sample(projected)['items']] == [3]
    assert [row['id'] for row in sample(projected, 2)['items']] == [1, 4, 5, 8]


def test_missing_members_are_unavailable_not_empty_or_a_raw_inventory_fallback(projected):
    with projected.begin() as connection: connection.execute(delete(vectors.members).where(vectors.members.c.wave_id == 1))
    with pytest.raises(rm.ProjectionUnavailable, match='mesma geração'): sample(projected)


def test_unknown_or_changed_quantitative_revision_cannot_publish_mixed_sample(projected, monkeypatch):
    with projected.begin() as connection, panels.building(connection, rm.state(connection)['tenant_id']) as view:
        current = vectors.read(connection, rm.state(connection), 'wave', 1)
        with pytest.raises(rm.ProjectionUnavailable, match='revisão quantitativa'):
            samples.compose(view, 1, dict(objects=current['values']['objects'], quantitative_generation=current['generation']))
    original = panels.View.report_object_details
    def changed(view, *args, **options):
        result = original(view, *args, **options)
        view.connection.execute(update(vectors.heads).where(vectors.heads.c.tenant_id == view.tenant)
            .values(version=vectors.heads.c.version+1))
        return result
    monkeypatch.setattr(panels.View, 'report_object_details', changed)
    with pytest.raises(rm.ProjectionUnavailable, match='revisão quantitativa'): sample(projected)


def test_rebuild_collects_old_members_in_bounded_units_and_keeps_new_generation(projected):
    original = read(projected)['generation']
    vectors.configure_producer(projected, enabled=True, rebuild=True)
    finish(projected, 1)
    current = read(projected)['generation']
    assert current != original and sample(projected)['items']
    with projected.connect() as connection:
        assert not connection.execute(select(vectors.members.c.object_id).where(vectors.members.c.generation == original).limit(1)).first()
        assert connection.execute(select(vectors.members.c.object_id).where(vectors.members.c.generation == current).limit(1)).first()


def test_schema57_does_not_scan_or_rebuild_existing_enabled_generations_at_startup(projected):
    from app import production_migrations as migrations
    with projected.begin() as connection:
        # The projected fixture already ran the v148 live producer.
        rm.flight_live_inputs.metadata.drop_all(connection)
    migrations.migrate(projected, main.Base.metadata)
    with projected.begin() as connection:
        current = rm.state(connection)
        active = read(projected)['generation']
        # Simulate an already enabled v56 producer with its old numeric policy.
        raw = connection.scalar(select(vectors.generations.c.policy_json).where(vectors.generations.c.generation == active))
        policy = json.loads(raw); policy.pop('object_membership_version')
        raw = rm.dumps(policy)
        connection.execute(update(vectors.generations).where(vectors.generations.c.generation == active)
            .values(policy_json=raw, policy_hash=hashlib.sha256(raw.encode()).hexdigest()))
        vectors.members.drop(connection)
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=59'))
        saved = {table.name: list(connection.execute(select(table))) for table in (rm.control, rm.ledger, vectors.heads, vectors.generations, vectors.cells)}
    statements = []
    def capture(_c, _cu, sql, *_): statements.append(' '.join(sql.lower().split()))
    event.listen(projected, 'before_cursor_execute', capture)
    try:
        assert migrations.migrate(projected, main.Base.metadata) == migrations.PRODUCTION_SCHEMA_VERSION
        assert migrations.migrate(projected, main.Base.metadata) == migrations.PRODUCTION_SCHEMA_VERSION
    finally: event.remove(projected, 'before_cursor_execute', capture)
    with projected.connect() as connection:
        for table in (rm.control, rm.ledger, vectors.heads, vectors.generations, vectors.cells): assert list(connection.execute(select(table))) == saved[table.name]
        assert not connection.execute(select(vectors.members)).first()
    assert not any(' from '+name+' ' in sql or ' join '+name+' ' in sql for sql in statements
        for name in ('objects', rm.ledger.name, 'transfer_queue_items'))
    with pytest.raises(rm.ProjectionUnavailable): sample(projected)
    finish(projected, 1)
    assert read(projected)['generation'] != active and sample(projected)['items']


def test_twenty_sample_points_stay_bounded_with_larger_unrelated_inventory(projected):
    if projected.dialect.name != 'postgresql': pytest.skip('Natural PostgreSQL READ ONLY execution plans')
    # Give this wave more than twenty real, applied members.
    with projected.begin() as connection:
        connection.execute(insert(main.ObjectRecord), [dict(id=i, source_id=1, wave_id=1, object_key='sample-'+str(i),
            size_bytes=1, storage_class='STANDARD', state='DISCOVERED') for i in range(100, 131)])
    settle(projected); finish(projected)
    active, version = (read(projected)[key] for key in ('generation', 'version'))
    # Real domain rows in a different wave are deliberately not yet applied.
    # Unrelated retained namespaces enlarge only derived physical indexes.
    with projected.begin() as connection:
        connection.execute(insert(main.Source), dict(id=2, name='unrelated', s3_bucket='other',
            destination_bucket='other', aws_region='us-east-1'))
        connection.execute(insert(main.Wave), dict(id=90, source_id=2, name='unrelated', max_bytes=1,
            restore_days=7, restore_tier='BULK'))
        connection.execute(insert(main.ObjectRecord), [dict(id=i, source_id=2, wave_id=90, object_key='other-'+str(i),
            size_bytes=1, storage_class='STANDARD', state='DISCOVERED') for i in range(10000, 30000)])
        connection.execute(insert(rm.ledger), [dict(tenant_id='retained-namespace', entity_type='objects',
            entity_id=i, payload_json='{}') for i in range(10000, 30000)])
        connection.execute(insert(vectors.members), [dict(tenant_id='retained-namespace', generation='f'*32,
            object_id=i, wave_id=90) for i in range(10000, 30000)])
        for table in ('objects', rm.ledger.name, vectors.members.name): connection.execute(text('ANALYZE '+table))
    queries = []
    def capture(_c, _cu, sql, params, *_):
        normalized = ' '.join(sql.lower().split())
        if any(' from '+table+' ' in normalized for table in ('objects', rm.ledger.name, vectors.members.name)):
            queries.append((sql, params))
    with projected.begin() as connection:
        connection.execute(text('SET TRANSACTION READ ONLY'))
        event.listen(connection, 'before_cursor_execute', capture)
        try:
            with panels.building(connection, rm.state(connection)['tenant_id']) as view:
                result = samples.compose(view, 1, dict(objects=34, quantitative_generation=active, quantitative_version=version))
        finally: event.remove(connection, 'before_cursor_execute', capture)
        assert len(result['items']) == 20 and result['items'][-1]['id'] == 116
        assert result['total'] == 34 and len(queries) == 3
        def nodes(plan):
            yield plan
            for child in plan.get('Plans', []): yield from nodes(child)
        for sql, params in queries:
            plan = connection.exec_driver_sql('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) '+sql, params).scalar()[0]['Plan']
            assert plan['Actual Rows'] == 20
            assert not any(node['Node Type'] in {'Seq Scan', 'Sort', 'Aggregate'} for node in nodes(plan))
            assert any(node['Node Type'] in {'Index Scan', 'Index Only Scan', 'Bitmap Index Scan'} for node in nodes(plan))
            assert not any(node.get('Rows Removed by Filter', 0) for node in nodes(plan)), (sql, plan)
            assert plan.get('Shared Hit Blocks', 0)+plan.get('Shared Read Blocks', 0) < 200


def test_frozen_v14_cleanup_cursors_translate_only_known_live_positions():
    from sqlalchemy import create_engine
    from app import console_generation_cleanup as cleanup
    assert cleanup.V14_TABLE_CONTRACT == '1ce2d9f67bb10b2476ee4094f03ebd2bcfde4a2ea32a037b9b9b75b579d793b9'
    engine = create_engine('sqlite+pysqlite:///:memory:')
    cases = [(0, '[7]', 'WORKING', True), (1, '["wave",7]', 'PENDING', True), (2, '[]', 'WORKING', True),
        (2, '[7]', 'WORKING', False), (3, '[7]', 'WORKING', False), (4, '[]', 'WORKING', False),
        (0, '[]', 'DONE', False), (0, '[]', 'FUTURE', False)]
    try:
        with engine.begin() as connection:
            cleanup.metadata.create_all(connection)
            count = len(cleanup.NAMESPACE_TABLES_V14)
            for identity, (offset, cursor, state, _translate) in enumerate(cases):
                connection.execute(insert(cleanup.checkpoints), dict(execution_id=str(identity), namespace='retired',
                    purpose='CANCEL', state=state, table_index=count+offset, cursor_json=cursor,
                    table_contract=cleanup.V14_TABLE_CONTRACT, not_before=AT, created_at=AT, updated_at=AT))
            cleanup.migrate_v14_checkpoints(connection)
            rows = list(connection.execute(select(cleanup.checkpoints).order_by(cleanup.checkpoints.c.execution_id)).mappings())
            for row, (offset, cursor, _state, translate) in zip(rows, cases):
                assert row['table_index'] == count+offset+int(translate) and row['cursor_json'] == cursor
                assert row['table_contract'] == (cleanup.V15_TABLE_CONTRACT if translate else cleanup.V14_TABLE_CONTRACT)
            cleanup.migrate_v14_checkpoints(connection)
            assert list(connection.execute(select(cleanup.checkpoints).order_by(cleanup.checkpoints.c.execution_id)).mappings()) == rows
    finally: engine.dispose()
