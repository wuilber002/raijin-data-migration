from copy import deepcopy
from datetime import datetime, timezone

import pytest
from sqlalchemy import create_engine, event, select

from app import console_flight_private_comparisons as comparisons
from app import console_flight_private_public as private_public
from app import console_flight_scope_builds as scopes
from app import console_source_raw_epochs as raw


NOW = datetime(2026, 12, 19, 15, tzinfo=timezone.utc)
CURRENT = {'tenant_id': 'tenant-a', 'generation': 'a' * 32, 'version': 9}
OWNER = {'generation': 'b' * 32, 'root_generation': 'a' * 32,
    'source_version': 9, 'scope_type': 'SOURCE', 'scope_id': 7,
    'state': 'DONE', 'phase': 'DONE', 'lane_state': 'DONE',
    'lane_generation': 'c' * 32}
CANDIDATE = {'waves': [{'wave_id': 11, 'status': 'TRANSFERRING'}],
    'transfer_lane': {'enabled': True, 'phases': [], 'idle_breakdown': {}},
    'generated_at': NOW, 'source_id': 7, 'project_id': None,
    'source_name': 'source-a', 'timeline_start_at': NOW,
    'timeline_content_end_at': NOW, 'timeline_future_padding_seconds': 0,
    'timeline_end_at': NOW, 'truncated': False}


def database():
    engine = create_engine('sqlite+pysqlite:///:memory:')
    with engine.begin() as connection:
        comparisons.install(connection)
    return engine


def patch_owner(monkeypatch, owner=None):
    value = dict(OWNER if owner is None else owner)
    monkeypatch.setattr(scopes, 'current',
                        lambda *_args, **_kwargs: dict(value))
    monkeypatch.setattr(scopes, '_get',
                        lambda *_args, **_kwargs: dict(value))
    monkeypatch.setattr(private_public, 'load',
                        lambda *_args, **_kwargs: deepcopy(CANDIDATE))


def test_records_exact_match_idempotently_without_public_approval(monkeypatch):
    engine = database(); patch_owner(monkeypatch)
    with engine.begin() as connection:
        first = comparisons.compare(connection, CURRENT,
            legacy=deepcopy(CANDIDATE), now=NOW, source_id=7)
        second = comparisons.compare(connection, CURRENT,
            legacy=deepcopy(CANDIDATE), now=NOW, source_id=7)
        rows = list(connection.execute(select(comparisons.receipts)))
    assert first == second
    assert len(rows) == 1
    assert first['state'] == 'MATCH'
    assert first['difference_path'] is None
    assert first['private_sha256'] == first['legacy_sha256']
    assert 'reader_approved' not in first


def test_records_first_exact_difference_without_replacing_match(monkeypatch):
    engine = database(); patch_owner(monkeypatch)
    changed = deepcopy(CANDIDATE)
    changed['waves'][0]['status'] = 'RESTORING'
    with engine.begin() as connection:
        match = comparisons.compare(connection, CURRENT,
            legacy=deepcopy(CANDIDATE), now=NOW, source_id=7)
        mismatch = comparisons.compare(connection, CURRENT,
            legacy=changed, now=NOW, source_id=7)
        history = comparisons.recent(connection, CURRENT, source_id=7)
    assert match['state'] == 'MATCH'
    assert mismatch['state'] == 'MISMATCH'
    assert mismatch['difference_path'] == '/waves/0/status'
    assert mismatch['private_sha256'] != mismatch['legacy_sha256']
    assert {row['receipt_id'] for row in history} == {
        match['receipt_id'], mismatch['receipt_id']}


def test_fails_closed_if_scope_owner_changes_during_private_load(monkeypatch):
    engine = database()
    values = [dict(OWNER), dict(OWNER, generation='d' * 32)]
    monkeypatch.setattr(scopes, 'current',
                        lambda *_args, **_kwargs: values.pop(0))
    monkeypatch.setattr(scopes, '_get',
                        lambda *_args, **_kwargs: dict(OWNER))
    monkeypatch.setattr(private_public, 'load',
                        lambda *_args, **_kwargs: deepcopy(CANDIDATE))
    with engine.begin() as connection:
        with pytest.raises(raw.Unavailable, match='OWNER_CHANGED'):
            comparisons.compare(connection, CURRENT,
                legacy=deepcopy(CANDIDATE), now=NOW, source_id=7)
        assert connection.execute(select(comparisons.receipts)).first() is None


@pytest.mark.parametrize('change', ('not_ready', 'oversized'))
def test_refuses_unverified_or_unbounded_candidate(monkeypatch, change):
    engine = database()
    owner = dict(OWNER)
    legacy = deepcopy(CANDIDATE)
    if change == 'not_ready':
        owner.update(state='BUILDING', phase='VERIFY')
    patch_owner(monkeypatch, owner)
    if change == 'oversized':
        legacy['oversized'] = 'x' * (comparisons.MAX_ENVELOPE + 1)
    with engine.begin() as connection:
        with pytest.raises(raw.Unavailable):
            comparisons.compare(connection, CURRENT, legacy=legacy,
                                now=NOW, source_id=7)


def test_records_exact_empty_scope_with_owner_as_material_generation(
        monkeypatch):
    engine = database()
    owner = dict(OWNER, lane_state='EMPTY', lane_generation=None)
    empty = {'waves': [], 'generated_at': NOW, 'truncated': False,
             'source_id': 7, 'project_id': None,
             'source_name': 'source-a'}
    patch_owner(monkeypatch, owner)
    monkeypatch.setattr(private_public, 'load',
                        lambda *_args, **_kwargs: deepcopy(empty))
    with engine.begin() as connection:
        receipt = comparisons.compare(connection, CURRENT,
            legacy=deepcopy(empty), now=NOW, source_id=7)
    assert receipt['state'] == 'MATCH'
    assert receipt['scope_generation'] == owner['generation']
    assert receipt['lane_generation'] == owner['generation']


def test_comparison_reads_only_private_storage(monkeypatch):
    engine = database(); patch_owner(monkeypatch)
    statements = []
    event.listen(engine, 'before_cursor_execute',
        lambda _c, _cursor, statement, _params, _context, _many:
        statements.append(statement.lower()))
    with engine.begin() as connection:
        comparisons.compare(connection, CURRENT,
            legacy=deepcopy(CANDIDATE), now=NOW, source_id=7)
    assert not any((' from waves ' in statement
                    or ' from objects ' in statement
                    or ' from transfer_queue_items ' in statement)
                   for statement in statements)


def test_partial_or_future_storage_fails_closed():
    engine = create_engine('sqlite+pysqlite:///:memory:')
    with engine.begin() as connection:
        comparisons.receipts.create(connection)
        connection.exec_driver_sql(
            'DROP INDEX ix_flight_private_comparison_scope')
        with pytest.raises(raw.Unavailable, match='STORAGE_INCOMPATIBLE'):
            comparisons.preflight(connection, mandatory=True)


def test_requires_explicit_transaction_before_any_storage_read(monkeypatch):
    engine = database(); patch_owner(monkeypatch)
    with engine.connect() as connection:
        with pytest.raises(RuntimeError, match='requires a transaction'):
            comparisons.compare(connection, CURRENT,
                legacy=deepcopy(CANDIDATE), now=NOW, source_id=7)
