"""Native chronological sampling, immutable texts and bounded durable progress."""
from datetime import timedelta
import hashlib
import json
import math
from uuid import uuid4

import pytest
from sqlalchemy import delete, event, select, text, update

from app import console_source_completion_curve as curve, console_source_completion_builds as builds
from app import console_read_models as rm, console_completion_texts as texts
from test_console_source_completion_builds import (model, context_model, frame_model, receipt_model,
    pricing_postgres, root, mutate, payload, AT, begin, drive as drive_build)


def decision(position):
    return dict(started_at=AT+timedelta(seconds=position//2, microseconds=position%2),
        worker_target=position%9, observed_lane_mbps=position*1.23456,
        observed_per_raiju_mbps=None if position%3 else .123456,
        host_capacity_factor=0 if position%5 else .8754, marginal_gain_mbps=-.0001*position,
        host_capacity_reason=None if position%2 else f'host-{position}', autoscale_reason=f'decisão 😀 {position}')


def seed(engine, count, *, edit=None, missing=(), foreign=False):
    values = {identity:decision(identity-1) for identity in range(1, count+1)}
    if edit: edit(values)
    # Trusted canonical-input fixture: no operational table exists in this
    # minimal model. The real Root/normalizer/SQL path has a separate test.
    documents, fragments, packets = [], [], {}
    for identity, item in values.items():
        artifact, checksum = uuid4().hex, texts.INITIAL_CHAIN
        raw = json.dumps({name:item[name] for name in texts.FIELDS}, ensure_ascii=True, sort_keys=True, separators=(',', ':'))
        for ordinal, start in enumerate(range(0, len(raw), texts.PART_CHARS)):
            body = raw[start:start+texts.PART_CHARS]; digest = hashlib.sha256(body.encode('ascii')).hexdigest()
            fragments.append(dict(artifact_id=artifact, part_id=ordinal, body=body, checksum=digest))
            checksum = texts.chain(checksum, ordinal, body, digest)
        ref = dict(v=texts.VERSION, artifact_id=artifact, batch_id=identity, source_id=1, wave_id=item.get('wave_id', 1),
            tracking='b'*32, revision='c'*32, chars=len(raw), parts=(len(raw)+texts.PART_CHARS-1)//texts.PART_CHARS,
            checksum=checksum, signature=hashlib.sha256(raw.encode('ascii')).hexdigest())
        documents.append(dict(protocol=texts.VERSION, created_at=AT, **{key:value for key,value in ref.items() if key != 'v'}))
        numeric = dict(wave_id=1, **{key:value for key,value in item.items() if key not in {*texts.FIELDS, 'wave_id'}})
        if 'wave_id' in item: numeric['wave_id'] = item['wave_id']
        packets[identity] = dict(payload('transfer_dispatch_batches', **numeric),
            completion_text_version=texts.VERSION, completion_text_ref=None if identity in missing else ref)
    with root(engine) as (connection, current):
        texts.metadata.create_all(connection)
        for identity in (1, 2): mutate(connection, current, curve.KIND, identity, None)
        if documents:
            connection.execute(texts.documents.insert(), documents)
            connection.execute(texts.fragments.insert(), fragments)
    for offset in range(0, count, 32):
        with root(engine) as (connection, current):
            for identity in range(offset+1, min(offset+33, count+1)):
                mutate(connection, current, curve.KIND, identity, packets[identity])
    if foreign:
        with root(engine) as (connection, current):
            mutate(connection, current, curve.KIND, 1000, payload(curve.KIND, 2, worker_target=999999))
    generation = begin(engine)
    drive_build(engine, generation, limit=64)
    with root(engine) as (connection, current): assert builds.advance(connection, current, generation, limit=1) == 1
    return generation, values


def drive(engine, generation, limit=7):
    for _ in range(1000):
        with root(engine) as (connection, current):
            if builds._get(connection, current, generation)['phase'] == 'COMPLETION_DOCUMENT': return
            assert 1 <= builds.advance(connection, current, generation, limit=limit) <= limit
    pytest.fail('Private completion curve did not reach its document phase')


def read(engine, generation):
    with engine.connect() as connection: return curve.result(connection, rm.state(connection), generation)


def full_curve(engine, generation):
    result = read(engine, generation)
    answer = []
    for ordinal, item in enumerate(result['points']):
        ref = item['text_reference']
        with engine.begin() as connection:
            parts = [texts.part(connection, ref, part)[0] for part in range(ref['parts'])]
        reasons = json.loads(''.join(parts))
        answer.append(dict({key:value for key,value in item.items() if key != 'text_reference'},
            host_reason=reasons['host_capacity_reason'], reason=reasons['autoscale_reason']))
    return answer


def native(values):
    ordered = sorted(values.items(), key=lambda row:(row[1]['started_at'], row[0]))
    def original(row):
        return tuple(row[name] for name in ('started_at', *curve.NUMBERS, *texts.FIELDS))
    sampled = ordered
    if len(ordered) > 120:
        sampled = ordered[::math.ceil(len(ordered)/120)]
        if original(sampled[-1][1]) != original(ordered[-1][1]): sampled = [*sampled, ordered[-1]]
    return [dict(at=item['started_at'], workers=item['worker_target'], lane_mbps=round(float(item['observed_lane_mbps'] or 0), 2),
        per_raiju_mbps=round(float(item['observed_per_raiju_mbps'] or 0), 2),
        host_capacity_factor=round(float(item['host_capacity_factor'] or 1), 2),
        marginal_gain_mbps=round(float(item['marginal_gain_mbps'] or 0), 2),
        host_reason=item['host_capacity_reason'], reason=item['autoscale_reason']) for _identity,item in sampled]


@pytest.mark.parametrize('count', [0, 1, 120, 121, 240, 241])
def test_whole_history_stride_thresholds_and_terminal_match_native_values(model, count):
    generation, values = seed(model, count)
    with model.connect() as connection:
        with pytest.raises(rm.ProjectionUnavailable): curve.result(connection, rm.state(connection), generation)
    drive(model, generation, limit=17)
    result = read(model, generation)
    assert result['total_decisions'] == count and result['stride'] == max(1, math.ceil(count/120))
    assert len(result['points']) <= 121
    assert full_curve(model, generation) == native(values)
    with root(model) as (connection, current):
        assert builds.advance(connection, current, generation, limit=1) == 1
        assert builds._get(connection, current, generation)['state'] == 'DONE'  # Private artifact, not a reader rollout.
        assert builds.advance(connection, current, generation, limit=1) == 0
        assert curve.advance(connection, current, generation, limit=1) == 0


@pytest.mark.parametrize('difference,extra', [('same',False), ('rounded',True), ('null-zero',True),
    ('signed-zero',False), ('text-tail',True), ('null-empty',True)])
def test_terminal_compares_original_tuple_not_id_rounding_preview_or_defaults(model, difference, extra):
    def edit(values):
        values[240] = dict(values[239], wave_id=2)  # Parent/ID are not members of the native tuple.
        if difference == 'rounded':
            values[239]['observed_lane_mbps'] = 200.001; values[240]['observed_lane_mbps'] = 200.002
        elif difference == 'null-zero':
            values[239]['host_capacity_factor'] = None; values[240]['host_capacity_factor'] = 0.
        elif difference == 'signed-zero':
            values[239]['observed_lane_mbps'] = 0.; values[240]['observed_lane_mbps'] = -0.
        elif difference == 'text-tail':
            for identity in (239, 240): values[identity]['host_capacity_reason'] = 'same long prefix 😀 '*900+str(identity)
        elif difference == 'null-empty':
            values[239]['host_capacity_reason'] = None; values[240]['host_capacity_reason'] = ''
    generation, values = seed(model, 240, edit=edit)
    drive(model, generation, limit=37)
    result = read(model, generation)
    assert len(result['points']) == 120+int(extra)
    assert full_curve(model, generation) == native(values)
    with model.connect() as connection:
        last = connection.execute(select(curve.points).order_by(curve.points.c.ordinal.desc()).limit(1)).mappings().one()
        assert last['batch_id'] == (240 if extra else 239)


def test_restart_and_operational_replacement_do_not_repair_or_change_the_frozen_curve(model):
    generation, values = seed(model, 17)
    with root(model) as (connection, current):
        assert curve.advance(connection, current, generation, limit=3) == 3
        mutate(connection, current, curve.KIND, 1, payload(curve.KIND, 2, worker_target=999))
        mutate(connection, current, curve.KIND, 2, None)
        mutate(connection, current, curve.KIND, 99999, payload(curve.KIND, 1, worker_target=999))
    if model.dialect.name == 'postgresql': model.dispose()
    drive(model, generation, limit=2)
    assert full_curve(model, generation) == native(values)


@pytest.mark.parametrize('ordering', ['reverse','tied'])
def test_time_id_order_and_nullable_wave_ignore_an_unprepared_foreign_source(model, ordering):
    def edit(values):
        for identity, item in values.items():
            item['started_at'] = AT+timedelta(seconds=7-identity if ordering == 'reverse' else 0)
        values[2]['wave_id'] = None
    generation, values = seed(model, 7, edit=edit, foreign=True)
    drive(model, generation, limit=1)
    assert full_curve(model, generation) == native(values)
    assert read(model, generation)['total_decisions'] == 7


def test_preparing_a_reference_later_does_not_repair_the_old_context_but_a_new_point_can_finish(model):
    generation, values = seed(model, 3, missing=(1,))
    with root(model) as (connection, current):
        original = json.loads(connection.scalar(select(rm.ledger.c.payload_json).where(
            rm.ledger.c.tenant_id == current['tenant_id'], rm.ledger.c.entity_type == curve.KIND, rm.ledger.c.entity_id == 1)))
        ref = texts.reference(connection, dict(v=texts.VERSION,batch_id=1,source_id=1,wave_id=1,tracking='b'*32,revision='c'*32))
        mutate(connection, current, curve.KIND, 1, dict(original, completion_text_ref=ref))
        before = list(connection.execute(select(curve.jobs)))
        with pytest.raises(rm.ProjectionUnavailable, match='históricos'): curve.advance(connection, current, generation, limit=3)
        assert list(connection.execute(select(curve.jobs))) == before
        assert connection.execute(select(curve.points)).first() is None
        builds.abort(connection, current, generation)
    replacement = begin(model)
    drive_build(model, replacement, limit=64)
    drive(model, replacement)
    assert full_curve(model, replacement) == native(values)


def test_materializing_a_sealed_curve_does_not_hold_or_release_another_sources_capture(model):
    generation, values = seed(model, 3)
    with root(model) as (connection, current):
        other = builds.begin(connection, current, 2)['generation']
        assert builds.contexts._head(connection, current)['capturing_generation'] == other
    drive(model, generation, limit=1)
    assert full_curve(model, generation) == native(values)
    with root(model) as (connection, current):
        builds.abort(connection, current, generation)
        assert builds.contexts._head(connection, current)['capturing_generation'] == other
        builds.abort(connection, current, other)


def test_unselected_texts_are_not_invented_or_loaded_to_finish_the_sampled_curve(model):
    generation, values = seed(model, 240, missing=tuple(range(2, 240, 2)))
    drive(model, generation, limit=31)
    assert full_curve(model, generation) == native(values)


def test_missing_canonical_document_cannot_commit_new_points_or_advance_the_cursor(model):
    generation, _values = seed(model, 3)
    with root(model) as (connection, current):
        connection.execute(update(texts.documents).where(texts.documents.c.batch_id == 1).values(protocol=99))
        before = list(connection.execute(select(curve.jobs)))
        with pytest.raises(rm.ProjectionUnavailable): curve.advance(connection, current, generation, limit=3)
        assert list(connection.execute(select(curve.jobs))) == before
        assert connection.execute(select(curve.points)).first() is None


@pytest.mark.parametrize('failure', ['crash', 'deadline'])
def test_point_cursor_and_terminal_write_rollback_together(model, monkeypatch, failure):
    generation, _values = seed(model, 3)
    with model.connect() as connection: before = list(connection.execute(select(curve.jobs)))
    original = curve._store
    def fail(connection, *args, **kwargs):
        result = original(connection, *args, **kwargs)
        if failure == 'crash': raise RuntimeError('crash after point')
        connection.info['console_projection_budget'] = (connection.get_transaction(), 0)
        return result
    monkeypatch.setattr(curve, '_store', fail)
    with root(model) as (connection, current):
        with pytest.raises(RuntimeError if failure == 'crash' else rm.ProjectionUnavailable):
            curve.advance(connection, current, generation, limit=1)
        assert list(connection.execute(select(curve.jobs))) == before
        assert connection.execute(select(curve.points)).first() is None


def test_parent_phase_and_final_curve_page_rollback_as_one_transaction(model, monkeypatch):
    generation, _values = seed(model, 3)
    with root(model) as (connection, current): curve.advance(connection, current, generation, limit=2)
    with model.connect() as connection:
        before = {table.name:list(connection.execute(select(table))) for table in (builds.jobs,curve.jobs,curve.points)}
    original = builds._save
    def fail(connection, current, job, summary, **values):
        original(connection, current, job, summary, **values)
        if values.get('phase') == 'COMPLETION_DOCUMENT': raise RuntimeError('crash after parent phase')
    monkeypatch.setattr(builds, '_save', fail)
    with root(model) as (connection, current):
        with pytest.raises(RuntimeError, match='parent phase'): builds.advance(connection, current, generation, limit=1)
        for table in (builds.jobs, curve.jobs, curve.points):
            assert list(connection.execute(select(table))) == before[table.name]


@pytest.mark.parametrize('corruption', ['protocol','root_generation','total','stride','cursor','lost_sample'])
def test_future_or_corrupt_checkpoints_are_not_reset_or_reinterpreted(model, corruption):
    generation, _values = seed(model, 3)
    with root(model) as (connection, current):
        changes = dict(protocol=99) if corruption == 'protocol' else dict(root_generation='f'*32) if corruption == 'root_generation' \
            else dict(total=2) if corruption == 'total' else dict(stride=3) if corruption == 'stride' \
            else dict(seen=1) if corruption == 'cursor' else dict(seen=1,samples=1,cursor_at=AT,cursor_id=1)
        connection.execute(update(curve.jobs).values(**changes))
        before = list(connection.execute(select(curve.jobs)))
        with pytest.raises(rm.ProjectionUnavailable): curve.advance(connection, current, generation, limit=1)
        assert list(connection.execute(select(curve.jobs))) == before


@pytest.mark.parametrize('corruption', ['missing','checksum','protocol','position','source','numeric'])
def test_reader_rejects_incomplete_or_corrupt_points_without_any_repair(model, corruption):
    generation, _values = seed(model, 3)
    drive(model, generation)
    with root(model) as (connection, current):
        key = curve.points.c.ordinal == 1
        if corruption == 'missing': connection.execute(delete(curve.points).where(key))
        elif corruption == 'checksum': connection.execute(update(curve.points).where(key).values(checksum='f'*64))
        else:
            raw = connection.scalar(select(curve.points.c.packet_json).where(key)); packet = json.loads(raw)
            if corruption == 'protocol': packet['v'] = 99
            elif corruption == 'position': packet['position'] = 2
            elif corruption == 'source': packet['input']['source_id'] = 2
            else: packet['input']['observed_per_raiju_mbps'] = 1729.
            raw = rm.dumps(packet)
            connection.execute(update(curve.points).where(key).values(packet_json=raw, checksum=hashlib.sha256(raw.encode()).hexdigest()))
        before = list(connection.execute(select(curve.points).order_by(curve.points.c.ordinal)))
        with pytest.raises(rm.ProjectionUnavailable): curve.result(connection, current, generation)
        assert list(connection.execute(select(curve.points).order_by(curve.points.c.ordinal))) == before


def test_one_or_ten_readers_do_not_start_jobs_or_touch_operational_history(model):
    generation, _values = seed(model, 3)
    drive(model, generation)
    counts = []
    for readers in (1, 10):
        statements = []
        def record(_c,_cu,statement,*_a): statements.append(' '.join(statement.lower().split()))
        event.listen(model, 'before_cursor_execute', record)
        try:
            for _ in range(readers):
                with model.begin() as connection:
                    if model.dialect.name == 'postgresql': connection.execute(text('SET TRANSACTION READ ONLY'))
                    current = rm.state(connection)
                    curve.result(connection, current, generation)
                    curve.text_part(connection, current, generation, 0, 0)
        finally: event.remove(model, 'before_cursor_execute', record)
        assert not any(statement.startswith(('insert ','update ','delete ')) or 'count(' in statement or 'sum(' in statement for statement in statements)
        assert not any(' from '+table+' ' in statement for statement in statements for table in ('objects','sources','waves','transfer_queue_items',curve.KIND))
        counts.append(sum(' from console_source_completion_curve_points ' in statement for statement in statements))
    assert counts[0] > 0 and counts[1] == 10*counts[0]


def test_natural_postgres_curve_point_plan_is_bounded_by_namespace_and_generation(model):
    if model.dialect.name != 'postgresql': pytest.skip('PostgreSQL EXPLAIN contract')
    generation, _values = seed(model, 3)
    drive(model, generation)
    with model.begin() as connection:
        connection.execute(text('''INSERT INTO console_source_completion_curve_points
            (tenant_id,generation,ordinal,protocol,batch_id,position,packet_json,checksum)
            SELECT 'other-namespace',md5(g::text),0,1,1,0,'{}',:checksum FROM generate_series(1,10000) g'''), dict(checksum='a'*64))
        connection.execute(text('ANALYZE console_source_completion_curve_points'))
        statement = 'EXPLAIN SELECT packet_json FROM console_source_completion_curve_points '
        statement += 'WHERE tenant_id=:tenant AND generation=:generation ORDER BY ordinal LIMIT 122'
        plan = '\n'.join(connection.execute(text(statement), dict(tenant='receipts', generation=generation)).scalars())
        assert 'Index' in plan and 'console_source_completion_curve_points_pkey' in plan
        assert 'Seq Scan' not in plan


def test_namespace_gc_resumes_curve_composite_keys_and_preserves_canonical_texts_and_neighbors(model):
    from app import console_generation_cleanup as cleanup
    generation, _values = seed(model, 3)
    drive(model, generation)
    with model.begin() as connection:
        originals = {table.name:list(connection.execute(select(table)).mappings()) for table in (curve.jobs,curve.points)}
        canonical = list(connection.execute(select(texts.documents).order_by(texts.documents.c.artifact_id)))
        for table in (curve.jobs, curve.points):
            for tenant in ('curve-retired','curve-neighbor'):
                for point in ('d'*32,'e'*32):
                    connection.execute(table.insert(), [dict(row,tenant_id=tenant,generation=point) for row in originals[table.name]])
    for table, expected in ((curve.jobs,2),(curve.points,6)):
        removed, cursor = 0, []
        for _ in range(10):
            with model.begin() as connection:
                page, after = cleanup._page(connection, cleanup._table(table.name), 'curve-retired', cursor, 2)
                removed += len(page); cursor = json.loads(rm.dumps(after))
                if len(page) < 2: break
        assert removed == expected
        with model.connect() as connection:
            assert connection.execute(select(table).where(table.c.tenant_id == 'curve-retired')).first() is None
            assert len(list(connection.execute(select(table).where(table.c.tenant_id == 'curve-neighbor')))) == expected
            assert list(connection.execute(select(texts.documents).order_by(texts.documents.c.artifact_id))) == canonical
    assert len(read(model, generation)['points']) == 3
