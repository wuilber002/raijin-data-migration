"""Actual Root compensation and seek-only Batch reasons, no provider calls."""

import json

import pytest
from sqlalchemy import delete, event, insert, select, text, update

from app import main, console_batch_capture as capture, console_batch_results as results
from app import console_batch_reasons as reasons, console_batch_recovery as recovery
from app import console_read_models as rm
from test_console_batch_capture import packet
from test_console_batch_recovery import model
from test_restore_diagnostics_contract import legacy
from test_restored_transfer_priority import session


def apply(connection, value, identities):
    for offset in range(0, len(identities), results.MAX_PAGE):
        page = sorted(identities[offset:offset+results.MAX_PAGE])
        payloads = results.payloads(connection, value.current, page)
        previous = {(capture.RESULTS, identity): raw for identity, raw in connection.execute(select(
            rm.ledger.c.entity_id, rm.ledger.c.payload_json).where(rm.ledger.c.tenant_id == value.tenant,
                rm.ledger.c.entity_type == capture.RESULTS, rm.ledger.c.entity_id.in_(page)))}
        batch = dict(previous=previous, deltas={}, ledger={}, history={})
        for identity in page:
            rm._apply(connection, value.current, capture.RESULTS, identity, payloads.get(identity), batch)
        rm._flush(connection, value.current, batch)


def all_reasons(connection, value, attempt=1, limit=17):
    found, cursor = [], None
    for _ in range(100):
        page = reasons.page(connection, value.tenant, attempt, after=cursor, limit=limit)
        found.extend(page['items'])
        cursor = page['next']
        if cursor is None:
            return found
    raise AssertionError('Reason seek did not finish')


def test_root_reasons_match_frozen_legacy_counts_order_ties_unicode_and_samples(session):
    value = model(session)
    rows = [dict(packet(i), task_status='FAILED', error_code='Tie', error_message=f'reason-{i}')
            for i in range(100, 260)]
    rows += [dict(packet(i), task_status='FAILED', error_code=code, error_message='shared')
             for i, code in enumerate(('Zebra', 'á', 'Å', 'Alpha', 'a', '😀'), 300)]
    rows += [dict(packet(i), task_status='FAILED', error_code='RestoreAlreadyInProgress',
                  error_message='accepted') for i in range(400, 407)]
    rows += [dict(packet(i), task_status='SUCCEEDED') for i in range(500, 505)]
    # Distinct sample keys, including an object whose owner differs from the
    # attempt owner. Keep duplicate keys when distinct results name one object.
    rows[0]['object_id'] = 2
    with value.engine.begin() as connection:
        connection.execute(insert(main.RestoreObjectResult), rows)
        apply(connection, value, [row['id'] for row in rows])
        actual = all_reasons(connection, value, limit=11)
        expected = legacy([(dict(http_status=None, **row), f"private-key-{row['object_id']}") for row in rows])
        assert actual == expected['reasons']
        assert actual[0]['count'] == 7 and actual[0]['sample_keys'] == ['private-key-1']*3
        tie = [row for row in actual if row['code'] == 'Tie']
        assert [row['message'] for row in tie] == [f'reason-{i}' for i in range(100, 260)]
        assert reasons.page(connection, 'different-namespace', 1) == dict(items=[], next=None)


def test_corrections_deletion_reparent_and_reimport_update_first_samples_and_remove_empty_groups(session):
    value = model(session)
    with value.engine.begin() as connection:
        connection.execute(insert(main.RestoreObjectResult), [packet(i) for i in range(100, 105)])
        apply(connection, value, list(range(100, 105)))
        first = connection.execute(select(reasons.groups)).mappings().one()
        assert first['count'] == 5 and first['first_result_id'] == 100
        for _ in range(2):
            apply(connection, value, [100, 101])
        assert all_reasons(connection, value)[0]['count'] == 5
        connection.execute(update(main.RestoreObjectResult).where(main.RestoreObjectResult.id == 100)
                           .values(task_status='SUCCEEDED'))
        connection.execute(delete(main.RestoreObjectResult).where(main.RestoreObjectResult.id == 101))
        connection.execute(update(main.RestoreObjectResult).where(main.RestoreObjectResult.id == 102)
                           .values(attempt_id=2))
        apply(connection, value, [100, 101, 102])
        row = connection.execute(select(reasons.groups)).mappings().one()
        assert row['count'] == 2 and row['first_result_id'] == 103
        connection.execute(update(main.Wave).where(main.Wave.id == 2).values(source_id=1))
        apply(connection, value, [102])
        assert all_reasons(connection, value, 2)[0]['count'] == 1
        connection.execute(delete(main.RestoreObjectResult).where(main.RestoreObjectResult.id.in_([103, 104])))
        apply(connection, value, [103, 104])
        assert all_reasons(connection, value) == []
        connection.execute(insert(main.RestoreObjectResult),
            dict(packet(101), task_status='FAILED', error_code='AccessDenied', error_message='new'))
        apply(connection, value, [101])
        assert all_reasons(connection, value) == [dict(code='AccessDenied', http_status=None,
            message='new', count=1, sample_keys=['private-key-1'])]


def test_root_rollback_preserves_reason_count_samples_references_cells_and_domain(session):
    value = model(session)
    with value.engine.begin() as connection:
        connection.execute(insert(main.RestoreObjectResult), packet(100))
        apply(connection, value, [100])
        before = dict(connection.execute(select(reasons.groups)).mappings().one())
    with pytest.raises(RuntimeError, match='crash'):
        with value.engine.begin() as connection:
            connection.execute(update(main.RestoreObjectResult).where(main.RestoreObjectResult.id == 100)
                               .values(task_status='SUCCEEDED'))
            apply(connection, value, [100])
            assert all_reasons(connection, value) == []
            raise RuntimeError('crash')
    with value.engine.connect() as connection:
        assert dict(connection.execute(select(reasons.groups)).mappings().one()) == before
        assert connection.scalar(select(recovery.references.c.reason_id)) == before['reason_id']
        assert connection.scalar(select(main.RestoreObjectResult.task_status)) == 'PENDING'
        saved = json.loads(connection.scalar(select(rm.ledger.c.payload_json).where(
            rm.ledger.c.entity_type == capture.RESULTS)))
        assert saved['batch_reason_id'] == before['reason_id']


def test_late_low_identity_and_removed_first_sample_preserve_result_order_not_key_order(session):
    value = model(session)
    with value.engine.begin() as connection:
        connection.execute(insert(main.ObjectRecord), [dict(id=i, source_id=1, wave_id=1,
            object_key=key, size_bytes=1) for i, key in enumerate(('z', 'a', 'm', 'b', 'late'), 3)])
        connection.execute(insert(main.RestoreObjectResult), [dict(packet(identity), object_id=obj)
            for identity, obj in ((100, 3), (200, 4), (300, 5), (400, 6))])
        apply(connection, value, [100, 200, 300, 400])
        assert all_reasons(connection, value)[0]['sample_keys'] == ['z', 'a', 'm']
        connection.execute(insert(main.RestoreObjectResult), dict(packet(50), object_id=7))
        apply(connection, value, [50])
        assert all_reasons(connection, value)[0]['sample_keys'] == ['late', 'z', 'a']
        connection.execute(delete(main.RestoreObjectResult).where(main.RestoreObjectResult.id == 50))
        apply(connection, value, [50])
        connection.execute(update(main.RestoreObjectResult).where(main.RestoreObjectResult.id == 100)
                           .values(task_status='SUCCEEDED'))
        apply(connection, value, [100])
        assert all_reasons(connection, value)[0]['sample_keys'] == ['a', 'm', 'b']
        assert connection.scalar(select(reasons.groups.c.first_result_id)) == 200


def test_sample_refresh_is_writer_only_and_requires_object_evidence(session):
    value = model(session)
    with value.engine.begin() as connection:
        connection.execute(insert(main.RestoreObjectResult), packet(100))
        apply(connection, value, [100])
        connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.id == 1).values(object_key='renamed'))
        # Reads consume the committed sample, never repair from current domain.
        assert all_reasons(connection, value)[0]['sample_keys'] == ['private-key-1']
        apply(connection, value, [100])
        assert all_reasons(connection, value)[0]['sample_keys'] == ['renamed']
    # A malformed selected packet cannot invent membership with a missing key.
    with pytest.raises(results.BatchInputPending, match='reconciliation'):
        with value.engine.begin() as connection:
            raw = results.payloads(connection, value.current, [100])[100]
            reasons.replace(connection, value.current, [100], {100: dict(raw, batch_o=999)})
    with value.engine.connect() as connection:
        assert all_reasons(connection, value)[0]['sample_keys'] == ['renamed']
        assert connection.scalar(select(recovery.references.c.object_id)) == 1


@pytest.mark.parametrize('cursor', [(0, 'x', 1, 'a'*64), (-1, 'x', True, 'a'*64),
    (-1, '', 1, 'a'*64), (-1, 'x', 1, 'not-a-hash'), ['not-a-cursor'], (-1, 'x', 0, 'a'*64)])
def test_invalid_cursor_and_limit_do_not_query_any_table(session, cursor):
    value = model(session)
    statements = []
    def record(_c, _cu, sql, *_a):
        statements.append(sql)
    with value.engine.connect() as connection:
        event.listen(connection, 'before_cursor_execute', record)
        try:
            with pytest.raises(ValueError, match='cursor'):
                reasons.page(connection, value.tenant, 1, after=cursor)
            for limit in (0, 101, True, -1):
                with pytest.raises(ValueError, match='size'):
                    reasons.page(connection, value.tenant, 1, limit=limit)
        finally:
            event.remove(connection, 'before_cursor_execute', record)
    assert statements == []


def test_incompatible_evidence_is_not_replaced_or_advertised_as_zero(session):
    value = model(session)
    with value.engine.begin() as connection:
        connection.execute(insert(main.RestoreObjectResult), packet(100))
        apply(connection, value, [100])
        connection.execute(update(reasons.groups).values(policy_version=999))
    with value.engine.connect() as connection:
        with pytest.raises(ValueError, match='Incompatible'):
            all_reasons(connection, value)
    with pytest.raises(ValueError, match='Incompatible'):
        with value.engine.begin() as connection:
            apply(connection, value, [100])
    with value.engine.connect() as connection:
        assert connection.scalar(select(reasons.groups.c.count)) == 1


def test_paginated_read_uses_only_persisted_reason_index_in_read_only_postgres(session):
    if session.get_bind().dialect.name != 'postgresql':
        pytest.skip('PostgreSQL natural planner and READ ONLY invariant')
    value = model(session)
    rows = [dict(packet(i), task_status='FAILED', error_code=f'Code-{i%7}', error_message=str(i))
            for i in range(100, 3100)]
    with value.engine.begin() as connection:
        connection.execute(insert(main.RestoreObjectResult), rows)
        apply(connection, value, [row['id'] for row in rows])
        connection.execute(text('ANALYZE console_batch_reason_groups'))
        # A dense separate owner must not turn a top-three sample into a
        # scan/aggregate of all its members. This is only derived test data.
        connection.execute(insert(recovery.references), [dict(tenant_id=value.tenant,
            result_id=i, attempt_id=999, wave_id=1, source_id=1, object_id=1,
            reason_id='a'*64) for i in range(10000, 20000)])
        connection.execute(text('ANALYZE console_batch_result_references'))
        first = reasons.page(connection, value.tenant, 1, limit=5)
    recorded = []
    def record(_c, _cu, sql, parameters, *_a):
        recorded.append((sql, parameters))
    with value.engine.begin() as connection:
        connection.execute(text('SET TRANSACTION READ ONLY'))
        event.listen(connection, 'before_cursor_execute', record)
        try:
            following = reasons.page(connection, value.tenant, 1, after=first['next'], limit=5)
        finally:
            event.remove(connection, 'before_cursor_execute', record)
        assert len(following['items']) == 5 and following['next'] is not None
        assert len(recorded) == 1
        sql, parameters = recorded[0]
        assert 'OFFSET' not in sql.upper() and 'restore_object_results' not in sql
        assert 'objects' not in sql and 'console_batch_result_references' not in sql
        plan = connection.exec_driver_sql('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) '+sql, parameters).scalar_one()[0]['Plan']
        def nodes(plan):
            return [plan]+[node for child in plan.get('Plans', []) for node in nodes(child)]
        found = nodes(plan)
        assert not any(node['Node Type'] in {'Sort', 'Aggregate', 'Seq Scan'} for node in found), plan
        assert any(node.get('Index Name') == 'ix_console_batch_reason_order' for node in found), plan
        assert plan['Actual Rows'] == 6
        assert plan.get('Shared Hit Blocks', 0)+plan.get('Shared Read Blocks', 0) < 100, plan
        member_queries = []
        def members_record(_c, _cu, sql, parameters, *_a):
            member_queries.append((sql, parameters))
        event.listen(connection, 'before_cursor_execute', members_record)
        try:
            key = (999, 'a'*64)
            assert len(reasons._members(connection, value.tenant, [key]).get(key, [])) == 3
        finally:
            event.remove(connection, 'before_cursor_execute', members_record)
        sql, parameters = member_queries[-1]
        plan = connection.exec_driver_sql('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) '+sql, parameters).scalar_one()[0]['Plan']
        found = nodes(plan)
        assert not any(node['Node Type'] in {'Sort', 'Aggregate', 'Seq Scan'} for node in found), plan
        assert any(node.get('Index Name') == 'ix_console_batch_ref_reason' for node in found), plan
        assert plan['Actual Rows'] == 3
        assert plan.get('Shared Hit Blocks', 0)+plan.get('Shared Read Blocks', 0) < 100, plan


@pytest.mark.parametrize('corruption', [dict(samples_json='null'),dict(samples_json='{}'),
    dict(samples_json='["'+'x'*2049+'"]'),dict(samples_json='x'*50000),
    dict(samples_json='['*2000+'0'+']'*2000),dict(first_result_id=0),dict(sort_count=-2)])
def test_reason_page_validates_bounded_lookahead_before_emitting_cursor(session,monkeypatch,corruption):
    from app import restore_diagnostics as kernel
    value=model(session)
    with value.engine.begin() as connection:
        for number,code in enumerate(('A','B'),1):
            body=[code,None,'reason']
            row=dict(tenant_id=value.tenant,attempt_id=1,reason_id=kernel.reason_identity(body),
                policy_version=kernel.VERSION,code=code,http_status=None,message='reason',count=1,
                sort_count=-1,first_result_id=number,samples_json='["sample"]')
            connection.execute(insert(reasons.groups),row | (corruption if number==2 else {}))
    observed=[]
    original=reasons.decode
    def decode(row):
        observed.append(len(row['samples_json']))
        return original(row)
    monkeypatch.setattr(reasons,'decode',decode)
    with value.engine.connect() as connection,pytest.raises(ValueError):
        reasons.page(connection,value.tenant,1,limit=1)
    assert observed and max(observed)<=reasons.MAX_SAMPLES_JSON+1


def test_reason_page_preserves_maximum_unicode_samples_and_duplicate_keys(session):
    from app import restore_diagnostics as kernel
    value=model(session)
    samples=['😀'*2048]*3
    with value.engine.begin() as connection:
        body=['AccessDenied',403,'denied']
        connection.execute(insert(reasons.groups),dict(tenant_id=value.tenant,attempt_id=1,
            reason_id=kernel.reason_identity(body),policy_version=kernel.VERSION,code=body[0],http_status=body[1],
            message=body[2],count=3,sort_count=-3,first_result_id=1,samples_json=rm.dumps(samples)))
        assert reasons.page(connection,value.tenant,1)['items'][0]['sample_keys']==samples
