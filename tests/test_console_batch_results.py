"""Bounded packets and actual Root replacement, still without capture activation."""

from itertools import product
import json

import pytest
from sqlalchemy import delete, event, insert, select, text, update

from app import main, console_batch_capture as capture, console_batch_results as results
from app import console_batch_recovery as recovery, console_read_models as rm
from test_console_batch_capture import packet
from test_console_batch_recovery import model
from test_restore_diagnostics_contract import legacy
from test_restored_transfer_priority import session


def row(**values):
    result = dict(attempt_id=1, object_id=1, wave_id=1, source_id=1, task_status='PENDING',
                  error_code=None, http_status=None, error_message=None)
    result.update(values)
    return result


def stored(connection, tenant):
    return {identity: json.loads(raw) for identity, raw in connection.execute(select(
        rm.cells.c.scope_id, rm.cells.c.metrics_json).where(rm.cells.c.tenant_id == tenant,
            rm.cells.c.scope_type == results.SCOPE, rm.cells.c.dimension == results.DIMENSION))}


def counter_values(connection, tenant, attempt=1):
    raw = connection.scalar(select(rm.cells.c.metrics_json).where(rm.cells.c.tenant_id == tenant,
        rm.cells.c.scope_type == results.SCOPE, rm.cells.c.scope_id == attempt, rm.cells.c.dimension == results.DIMENSION))
    values = json.loads(raw) if raw is not None else {}
    return {key: values.get(key, 0) for key in ('objects', *results.kernel.COUNTERS)}


def test_packet_prefix_preserves_exact_legacy_diagnosis_including_delimiter_boundary():
    delimiter = ' (Service:'
    messages = [None, '', 'provider message', '🚀'*2000,
        *('x'*at+delimiter+' S3, full unbounded provider detail' for at in (0, 489, 490, 498, 499, 500, 501, 511)),
        'é'*499+' '+delimiter+' ignored']
    for status, code, message in product(('PENDING', ' pending', 'SUCCEEDED', 'SUCCEEDED ', 'FAILED'),
            (None, '', 'RestoreAlreadyInProgress', 'AccessDenied'), messages):
        original = row()
        original.update(task_status=status, error_code=code, error_message=message, http_status=403)
        encoded = results.encode(dict(original, error_message=message[:results.MESSAGE_PREFIX] if message else message))
        expected = legacy([(original, 'unused-key')])
        assert expected[encoded['batch_counter']] == 1
        assert (encoded['batch_reason'] is None) == (not expected['reasons'])
        if expected['reasons']:
            reason = expected['reasons'][0]
            assert encoded['batch_reason'] == [reason['code'], reason['http_status'], reason['message']]
        assert 'unused-key' not in repr(encoded)


@pytest.mark.parametrize('mutation', [dict(batch_v=True), dict(batch_v=999), dict(batch_reason_id='wrong'),
    dict(batch_counter='unproven'), dict(s=True), dict(batch_o=-1), dict(provider_body='x'*100000)])
def test_invalid_or_old_packets_are_not_silently_counted(mutation):
    encoded = results.encode(row())
    encoded.update(mutation)
    with pytest.raises(ValueError):
        results.contributions(encoded)


def test_point_read_limits_provider_text_and_never_loads_object_keys(session):
    value = model(session)
    message = 'é'*499+' (Service: S3, '+('private-provider-tail'*100000)
    with value.engine.begin() as connection:
        connection.execute(insert(main.RestoreObjectResult), dict(packet(100), error_message=message))
    statements = []
    def record(_c, _cu, sql, *_a):
        statements.append(sql)
    event.listen(value.engine, 'before_cursor_execute', record)
    try:
        with value.engine.begin() as connection:
            actual = {identity: payload for (_kind, identity), payload in
                rm._payloads(connection, [dict(entity_type=capture.RESULTS, entity_id=100)]).items()}
    finally:
        event.remove(value.engine, 'before_cursor_execute', record)
    assert actual[100]['batch_reason'][2] == 'é'*499
    assert actual[100]['batch_reason_id'] == results.kernel.reason_identity(actual[100]['batch_reason'])
    point = [sql.lower() for sql in statements if 'from restore_object_results' in sql.lower()]
    assert len(point) == 1 and 'substr(restore_object_results.error_message' in point[0]
    assert 'objects.object_key' not in point[0] and 'report_key' not in point[0]
    assert 'private-provider-tail' not in repr(actual) and 'private-key' not in repr(actual)


def test_current_attempt_wave_owner_controls_coverage_not_referenced_object_owner(session):
    value = model(session)
    with value.engine.begin() as connection:
        connection.execute(insert(main.RestoreObjectResult), [dict(packet(100), object_id=2), dict(packet(101, 2), object_id=1)])
        actual = results.payloads(connection, value.current, [100, 101])
        assert set(actual) == {100} and actual[100]['batch_o'] == 2
        connection.execute(update(main.Wave).where(main.Wave.id == 2).values(source_id=1))
        actual = results.payloads(connection, value.current, [100, 101])
        assert actual[101]['s'] == 1 and actual[101]['w'] == 2 and actual[101]['batch_a'] == 2


def test_invalid_page_and_namespace_are_rejected_without_unbounded_read(session):
    value = model(session)
    statements = []
    def record(_c, _cu, sql, *_a):
        statements.append(sql)
    event.listen(value.engine, 'before_cursor_execute', record)
    try:
        with value.engine.begin() as connection:
            for identities in ([1, 1], [2, 1], [True], [0], list(range(1, 514))):
                with pytest.raises(ValueError):
                    results.payloads(connection, value.current, identities)
            assert results.payloads(connection, value.current, []) == {}
            assert statements == []
            with pytest.raises(ValueError, match='namespace'):
                results.payloads(connection, dict(value.current, tenant_id='other'), [100])
    finally:
        event.remove(value.engine, 'before_cursor_execute', record)
    assert not any('from restore_object_results' in sql.lower() for sql in statements)


def test_actual_root_replaces_counters_and_references_after_update_move_delete_and_reimport(session):
    value = model(session)
    with value.engine.begin() as connection:
        connection.execute(insert(main.RestoreObjectResult), [packet(100),
            dict(packet(101), task_status='FAILED', error_code='RestoreAlreadyInProgress')])
        for _ in range(2):
            for identity, payload in results.payloads(connection, value.current, [100, 101]).items():
                assert rm._apply(connection, value.current, capture.RESULTS, identity, payload) == {(results.SCOPE, 1)}
        assert counter_values(connection, value.tenant) == dict(objects=2, raw_succeeded=0,
            accepted_equivalent=1, unexpected_failed=0, pending_evidence=1)
        connection.execute(update(main.RestoreObjectResult).where(main.RestoreObjectResult.id == 100).values(task_status='SUCCEEDED'))
        rm._apply(connection, value.current, capture.RESULTS, 100, results.payloads(connection, value.current, [100])[100])
        assert counter_values(connection, value.tenant)['raw_succeeded'] == 1
        connection.execute(update(main.RestoreObjectResult).where(main.RestoreObjectResult.id == 100).values(attempt_id=2))
        assert results.payloads(connection, value.current, [100]) == {}
        rm._apply(connection, value.current, capture.RESULTS, 100, None)
        assert counter_values(connection, value.tenant)['objects'] == 1
        assert connection.scalar(select(recovery.references.c.result_id).where(recovery.references.c.result_id == 100)) is None
        connection.execute(update(main.Wave).where(main.Wave.id == 2).values(source_id=1))
        rm._apply(connection, value.current, capture.RESULTS, 100, results.payloads(connection, value.current, [100])[100])
        assert counter_values(connection, value.tenant, 2)['raw_succeeded'] == 1
        connection.execute(delete(main.RestoreObjectResult).where(main.RestoreObjectResult.id == 100))
        rm._apply(connection, value.current, capture.RESULTS, 100, None)
        assert 2 not in stored(connection, value.tenant)
        connection.execute(insert(main.RestoreObjectResult), dict(packet(100), task_status='FAILED', error_code='AccessDenied'))
        rm._apply(connection, value.current, capture.RESULTS, 100, results.payloads(connection, value.current, [100])[100])
        assert counter_values(connection, value.tenant) == dict(objects=2, raw_succeeded=0,
            accepted_equivalent=1, unexpected_failed=1, pending_evidence=0)
        assert connection.execute(select(recovery.references.c.attempt_id).where(
            recovery.references.c.result_id == 100)).scalar_one() == 1


def test_root_rollback_keeps_domain_counters_ledger_and_owner_reference_together(session):
    value = model(session)
    with value.engine.begin() as connection:
        connection.execute(insert(main.RestoreObjectResult), packet(100))
        rm._apply(connection, value.current, capture.RESULTS, 100, results.payloads(connection, value.current, [100])[100])
    with pytest.raises(RuntimeError, match='simulated crash'):
        with value.engine.begin() as connection:
            connection.execute(update(main.RestoreObjectResult).where(main.RestoreObjectResult.id == 100).values(task_status='SUCCEEDED'))
            rm._apply(connection, value.current, capture.RESULTS, 100, results.payloads(connection, value.current, [100])[100])
            assert counter_values(connection, value.tenant)['raw_succeeded'] == 1
            raise RuntimeError('simulated crash')
    with value.engine.connect() as connection:
        assert connection.scalar(select(main.RestoreObjectResult.task_status)) == 'PENDING'
        assert counter_values(connection, value.tenant)['pending_evidence'] == 1
        saved = json.loads(connection.scalar(select(rm.ledger.c.payload_json).where(rm.ledger.c.entity_type == capture.RESULTS)))
        assert saved['batch_counter'] == 'pending_evidence'
        assert connection.scalar(select(recovery.references.c.attempt_id)) == 1


def test_root_batch_of_thousand_uses_two_reference_pages_and_only_private_report_scope(session):
    value = model(session)
    encoded = results.encode(row())
    with value.engine.begin() as connection:
        batch = dict(previous={}, deltas={}, ledger={}, history={}, panel_scopes={}, inventory_changes={})
        for identity in range(1, 1001):
            assert rm._apply(connection, value.current, capture.RESULTS, identity, encoded, batch) == {(results.SCOPE, 1)}
        assert batch['panel_scopes'] == {'report': {(results.SCOPE, 1)}}
        statements = []
        def record(_c, _cu, sql, *_a):
            statements.append(sql.lower())
        event.listen(connection, 'before_cursor_execute', record)
        try:
            rm._flush(connection, value.current, batch)
        finally:
            event.remove(connection, 'before_cursor_execute', record)
        assert len([sql for sql in statements if sql.startswith('insert into console_batch_result_references')]) == 2
        assert not any('from waves' in sql or 'from transfer_queue_items' in sql for sql in statements)
        object_reads = [sql for sql in statements if 'from objects' in sql]
        assert len(object_reads) == 2 and all('where objects.id in' in sql for sql in object_reads)
        assert counter_values(connection, value.tenant)['objects'] == 1000
        assert list(connection.scalars(select(rm.cells.c.scope_type).distinct())) == [results.SCOPE]
        rm.facts.sync(connection, value.tenant, batch['ledger'])
        assert connection.execute(select(rm.facts.facts.c.entity_id).where(
            rm.facts.facts.c.entity_type == capture.RESULTS).limit(1)).first() is None
    assert capture.RESULTS not in rm.ENTITY_TABLES  # No bootstrap/activation via these hooks.


def test_root_payload_adapter_splits_thousand_result_identities_into_two_sql_pages(session):
    value = model(session)
    with value.engine.begin() as connection:
        connection.execute(insert(main.RestoreObjectResult), [packet(i) for i in range(1000, 2000)])
        statements = []
        def record(_c, _cu, sql, *_a):
            if 'FROM restore_object_results JOIN' in sql:
                statements.append(sql)
        event.listen(connection, 'before_cursor_execute', record)
        try:
            values = rm._payloads(connection, [dict(entity_type=capture.RESULTS, entity_id=i) for i in range(1000, 2000)])
        finally:
            event.remove(connection, 'before_cursor_execute', record)
        assert len(values) == 1000 and len(statements) == 2
        assert set(values) == {(capture.RESULTS, i) for i in range(1000, 2000)}


def test_actual_point_query_uses_bounded_result_and_object_seeks_in_read_only_postgres(session):
    if session.get_bind().dialect.name != 'postgresql':
        pytest.skip('PostgreSQL natural planner and READ ONLY invariant')
    value = model(session)
    with value.engine.begin() as connection:
        connection.execute(text('ALTER TABLE restore_object_results DISABLE TRIGGER console_capture'))
        connection.execute(insert(main.ObjectRecord), [dict(id=i, source_id=2, wave_id=2,
            object_key=f'outside-{i}', size_bytes=1) for i in range(1000, 11000)])
        connection.execute(insert(main.RestoreObjectResult),
            [dict(packet(i, 2), object_id=i) for i in range(1000, 11000)] + [packet(100), packet(101)])
        connection.execute(text('ANALYZE objects'))
        connection.execute(text('ANALYZE restore_object_results'))
    recorded = []
    def record(_c, _cu, sql, parameters, *_a):
        if 'FROM restore_object_results JOIN' in sql:
            recorded.append((sql, parameters))
    with value.engine.begin() as connection:
        connection.execute(text('SET TRANSACTION READ ONLY'))
        event.listen(connection, 'before_cursor_execute', record)
        try:
            assert set(results.payloads(connection, value.current, [100, 101])) == {100, 101}
        finally:
            event.remove(connection, 'before_cursor_execute', record)
        assert len(recorded) == 1
        sql, parameters = recorded[0]
        plan = connection.exec_driver_sql('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) '+sql, parameters).scalar_one()[0]['Plan']
    def nodes(plan):
        return [plan]+[node for child in plan.get('Plans', []) for node in nodes(child)]
    found = nodes(plan)
    assert not any(node['Node Type'] in {'Sort', 'Aggregate'} for node in found), plan
    original = [node for node in found if node.get('Relation Name') in {'objects', 'restore_object_results'}]
    assert len(original) == 2 and all('Index' in node['Node Type'] for node in original), plan
    assert all(node.get('Rows Removed by Filter', 0) <= 2 for node in original), plan
    assert plan['Actual Rows'] == 2 and plan.get('Shared Hit Blocks', 0)+plan.get('Shared Read Blocks', 0) < 100, plan
