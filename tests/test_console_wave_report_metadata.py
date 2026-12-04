"""Bounded operational scalars, not an ORM load of growing Wave/Source Texts."""

from datetime import datetime, timezone
from types import SimpleNamespace
import time

import pytest
from fastapi import HTTPException
from sqlalchemy import event, select, text, update

from app import main, console_read_models as rm, console_read_panels as panels
from app import console_wave_report_metadata as metadata
from test_restored_transfer_priority import session

AT = datetime(2026, 12, 3, tzinfo=timezone.utc)


@pytest.fixture
def model(session):
    session.add_all([main.Source(id=identity, name=f'source-{identity}', s3_bucket='bucket',
        aws_region='us-east-1', destination_bucket='dest', discovery_completed_at=AT,
        completion_estimate_json='ignored-source-text'*10000) for identity in (1, 2)])
    session.flush()
    session.add_all([main.Wave(id=identity, source_id=identity, name=f'wave-{identity}',
        status='RESTORE_REAPPROVAL_REQUIRED', max_bytes=1, restore_days=4, restore_tier='BULK',
        restore_reapproval_required=True, restore_reapproval_reason='😀'*10000+'last') for identity in (1, 2)])
    session.commit()
    with session.bind.begin() as connection:
        rm.install(connection)
        rm.scopes.configure(connection, rm.state(connection)['tenant_id'], source_id=1)
    return session.bind


def test_one_pk_preview_uses_no_full_wave_or_source_text_length_history_or_domain_write(model):
    statements = []
    with model.begin() as connection:
        if connection.dialect.name == 'postgresql':
            connection.execute(text('SET TRANSACTION READ ONLY'))
        with panels.building(connection, rm.state(connection)['tenant_id']) as view:
            def record(_c, _cu, sql, *_a): statements.append(' '.join(sql.lower().split()))
            event.listen(connection, 'before_cursor_execute', record)
            try:
                value = metadata.wave(view, 1)
                assert not view.session.identity_map and not view.session.new and not view.session.dirty
            finally:
                event.remove(connection, 'before_cursor_execute', record)
    assert value.restore_reapproval_reason == '😀'*metadata.TEXT_PREVIEW
    assert value.report_text_previews == {'restore_reapproval_reason': {'truncated': True, 'preview_chars': 2048}}
    assert rm.facts.timestamp(value.source.discovery_completed_at) == AT
    assert all(sql.startswith('select ') for sql in statements)
    assert not any(token in sql for sql in statements for token in
        ('length(', 'count(', 'sum(', ' offset ', 'completion_estimate_json', ' from objects ', ' from tasks '))
    wave_reads = [sql for sql in statements if ' from waves ' in sql]
    assert len(wave_reads) == 1 and 'substr(waves.restore_reapproval_reason,' in wave_reads[0]
    assert 'where waves.id =' in wave_reads[0] and 'join sources on sources.id = waves.source_id' in wave_reads[0]


@pytest.mark.parametrize('reason', [None, '', 'small reason', 'x'*2048])
def test_null_empty_short_and_exact_bound_values_are_not_mislabeled_as_truncated(model, reason):
    with model.begin() as connection:
        connection.execute(update(main.Wave).where(main.Wave.id == 1).values(restore_reapproval_reason=reason))
        with panels.building(connection, rm.state(connection)['tenant_id']) as view:
            value = metadata.wave(view, 1)
    assert value.restore_reapproval_reason == reason and value.report_text_previews == {}


def test_outside_cohort_missing_wave_and_outside_builder_cannot_return_other_metadata(model):
    with model.begin() as connection, panels.building(connection, rm.state(connection)['tenant_id']) as view:
        with pytest.raises(rm.ProjectionUnavailable): metadata.wave(view, 2)
        with pytest.raises(HTTPException) as error: metadata.wave(view, 999)
        assert error.value.status_code == 404
    with pytest.raises(RuntimeError): metadata.wave(SimpleNamespace(session=object()), 1)


def test_invalid_id_or_expired_shared_root_deadline_does_not_read_metadata(model):
    with model.begin() as connection:
        connection.info['console_projection_budget'] = (connection.get_transaction(), time.monotonic()-1)
        with panels.building(connection, rm.state(connection)['tenant_id']) as view:
            statements = []
            def record(_c, _cu, sql, *_a): statements.append(sql)
            event.listen(connection, 'before_cursor_execute', record)
            try:
                for identity in (False, 0, -1, 2**63):
                    with pytest.raises(ValueError): metadata.wave(view, identity)
                with pytest.raises(rm.ProjectionUnavailable): metadata.wave(view, 1)
                assert statements == []
            finally:
                event.remove(connection, 'before_cursor_execute', record)


def test_small_metadata_is_not_silently_truncated_when_declared_contract_is_corrupt(model):
    if model.dialect.name != 'sqlite':
        pytest.skip('PostgreSQL enforces the bounded VARCHAR before a reader can observe it')
    with model.begin() as connection:
        connection.execute(update(main.Wave).where(main.Wave.id == 1).values(batch_job_id='x'*129))
        with panels.building(connection, rm.state(connection)['tenant_id']) as view:
            with pytest.raises(rm.ProjectionUnavailable): metadata.wave(view, 1)


def test_actual_metadata_query_uses_natural_pk_plans_with_many_other_waves_and_sources(model):
    if model.dialect.name != 'postgresql': pytest.skip('PostgreSQL actual planner proof')
    with model.begin() as connection:
        connection.execute(main.Source.__table__.insert(), [dict(id=identity, name=f'other-{identity}',
            s3_bucket='other', destination_bucket='dest', aws_region='us-east-1') for identity in range(3, 2003)])
        connection.execute(main.Wave.__table__.insert(), [dict(id=identity, source_id=1, name=f'other-{identity}',
            max_bytes=1, restore_days=4, restore_tier='BULK') for identity in range(3, 10003)])
        connection.execute(text('ANALYZE waves')); connection.execute(text('ANALYZE sources'))
        with panels.building(connection, rm.state(connection)['tenant_id']) as view:
            queries = []
            def record(_c, _cu, sql, params, *_a):
                if ' FROM waves ' in sql.replace('\n', ' '): queries.append((sql, params))
            event.listen(connection, 'before_cursor_execute', record)
            try: assert metadata.wave(view, 1).id == 1
            finally: event.remove(connection, 'before_cursor_execute', record)
            assert len(queries) == 1
            sql, params = queries[0]
            plan = connection.exec_driver_sql('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) '+sql, params).scalar_one()[0]['Plan']
            def nodes(value): return [value]+[item for child in value.get('Plans', []) for item in nodes(child)]
            found = nodes(plan)
            assert plan['Actual Rows'] == 1
            assert not any(item['Node Type'] in {'Seq Scan', 'Sort', 'Aggregate'} for item in found), plan
            assert sum('Index' in item['Node Type'] for item in found) >= 2, plan
