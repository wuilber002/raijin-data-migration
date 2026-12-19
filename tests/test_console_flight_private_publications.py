from copy import deepcopy
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import create_engine, event, select

from app import console_flight_private_comparisons as comparisons
from app import console_flight_private_public as private_public
from app import console_flight_private_publications as publications
from app import console_flight_scope_builds as scopes
from app import console_source_raw_epochs as raw


NOW = datetime(2026, 12, 19, 18, tzinfo=timezone.utc)
CURRENT = {'tenant_id': 'tenant-a', 'generation': 'a' * 32, 'version': 11}
OWNER = {'generation': 'b' * 32, 'root_generation': 'a' * 32,
    'source_version': 11, 'scope_type': 'SOURCE', 'scope_id': 7,
    'state': 'DONE', 'phase': 'DONE', 'lane_state': 'DONE',
    'lane_generation': 'c' * 32}
CANDIDATE = {'waves': [], 'generated_at': NOW, 'truncated': False,
             'source_id': 7, 'project_id': None, 'source_name': 'source-a'}


def database():
    engine = create_engine('sqlite+pysqlite:///:memory:')
    with engine.begin() as connection:
        comparisons.install(connection)
        publications.install(connection)
    return engine


def patch_owner(monkeypatch, owner=None):
    value = dict(OWNER if owner is None else owner)
    monkeypatch.setattr(scopes, 'current',
                        lambda *_args, **_kwargs: dict(value))
    monkeypatch.setattr(scopes, '_get',
                        lambda *_args, **_kwargs: dict(value))


def receipt(position, *, state='MATCH', owner=None):
    owner = OWNER if owner is None else owner
    private_hash = f'{position + 1:064x}'
    legacy_hash = private_hash if state == 'MATCH' else f'{position + 101:064x}'
    return dict(tenant_id=CURRENT['tenant_id'],
        receipt_id=f'{position + 201:064x}', protocol=comparisons.PROTOCOL,
        root_generation=CURRENT['generation'],
        source_version=owner['source_version'], scope_type=owner['scope_type'],
        scope_id=owner['scope_id'], scope_generation=owner['generation'],
        lane_generation=owner['lane_generation'] or owner['generation'],
        state=state, private_sha256=private_hash,
        legacy_sha256=legacy_hash, private_bytes=100, legacy_bytes=100,
        difference_path=None if state == 'MATCH' else '/waves',
        compared_at=NOW + timedelta(seconds=position * 30))


def insert_matches(connection, count=3):
    connection.execute(comparisons.receipts.insert(),
                       [receipt(position) for position in range(count)])


def test_promotes_only_after_three_distinct_matches_spanning_one_minute(
        monkeypatch):
    engine = database(); patch_owner(monkeypatch)
    with engine.begin() as connection:
        connection.execute(comparisons.receipts.insert(),
                           [receipt(0), receipt(1)])
        with pytest.raises(raw.Unavailable, match='MATCHES_REQUIRED'):
            publications.promote(connection, CURRENT, source_id=7)
        connection.execute(comparisons.receipts.insert(), receipt(2))
        pointer = publications.promote(connection, CURRENT, source_id=7)
    assert pointer['scope_generation'] == OWNER['generation']
    assert pointer['material_generation'] == OWNER['lane_generation']
    assert pointer['match_count'] == 3
    assert (pointer['last_matched_at'] - pointer['first_matched_at']) \
        .total_seconds() == publications.MIN_MATCH_SPAN_SECONDS


def test_duplicate_or_too_close_matches_and_any_mismatch_block_promotion(
        monkeypatch):
    engine = database(); patch_owner(monkeypatch)
    with engine.begin() as connection:
        duplicate = [receipt(position) for position in range(3)]
        duplicate[1]['private_sha256'] = duplicate[0]['private_sha256']
        duplicate[1]['legacy_sha256'] = duplicate[0]['legacy_sha256']
        connection.execute(comparisons.receipts.insert(), duplicate)
        with pytest.raises(raw.Unavailable, match='MATCHES_REQUIRED'):
            publications.promote(connection, CURRENT, source_id=7)

    engine = database(); patch_owner(monkeypatch)
    with engine.begin() as connection:
        close = [receipt(position) for position in range(3)]
        close[1]['compared_at'] = NOW + timedelta(seconds=10)
        close[2]['compared_at'] = NOW + timedelta(seconds=20)
        connection.execute(comparisons.receipts.insert(), close)
        with pytest.raises(raw.Unavailable, match='MATCH_SPAN_REQUIRED'):
            publications.promote(connection, CURRENT, source_id=7)

    engine = database(); patch_owner(monkeypatch)
    with engine.begin() as connection:
        insert_matches(connection)
        connection.execute(comparisons.receipts.insert(),
                           receipt(3, state='MISMATCH'))
        with pytest.raises(raw.Unavailable, match='MISMATCH'):
            publications.promote(connection, CURRENT, source_id=7)


def test_protected_loader_rechecks_pointer_and_owner_without_operational_reads(
        monkeypatch):
    engine = database(); patch_owner(monkeypatch)
    monkeypatch.setattr(private_public, 'load',
                        lambda *_args, **_kwargs: deepcopy(CANDIDATE))
    statements = []
    event.listen(engine, 'before_cursor_execute',
        lambda _c, _cursor, statement, _params, _context, _many:
        statements.append(statement.lower()))
    with engine.begin() as connection:
        insert_matches(connection)
        publications.promote(connection, CURRENT, source_id=7)
        result = publications.load(connection, CURRENT, now=NOW, source_id=7)
    assert result == CANDIDATE
    assert not any((' from waves ' in statement
                    or ' from objects ' in statement
                    or ' from transfer_queue_items ' in statement)
                   for statement in statements)


def test_changed_owner_or_root_version_invalidates_pointer(monkeypatch):
    engine = database(); patch_owner(monkeypatch)
    monkeypatch.setattr(private_public, 'load',
                        lambda *_args, **_kwargs: deepcopy(CANDIDATE))
    with engine.begin() as connection:
        insert_matches(connection)
        publications.promote(connection, CURRENT, source_id=7)
        changed = dict(OWNER, generation='d' * 32)
        patch_owner(monkeypatch, changed)
        with pytest.raises(raw.Unavailable, match='STALE'):
            publications.load(connection, CURRENT, now=NOW, source_id=7)
        patch_owner(monkeypatch)
        with pytest.raises(raw.Unavailable, match='INCOMPATIBLE'):
            publications.load(connection, dict(CURRENT, version=12),
                              now=NOW, source_id=7)


def test_corrupt_match_receipt_cannot_authorize_publication(monkeypatch):
    engine = database(); patch_owner(monkeypatch)
    with engine.begin() as connection:
        insert_matches(connection)
        connection.execute(comparisons.receipts.update().where(
            comparisons.receipts.c.receipt_id == receipt(1)['receipt_id'])
            .values(difference_path='/impossible'))
        with pytest.raises(raw.Unavailable,
                           match='COMPARISON_INCOMPATIBLE'):
            publications.promote(connection, CURRENT, source_id=7)


def test_requires_explicit_transaction_and_partial_storage_fails_closed(
        monkeypatch):
    engine = database(); patch_owner(monkeypatch)
    with engine.connect() as connection:
        with pytest.raises(RuntimeError, match='requires a transaction'):
            publications.promote(connection, CURRENT, source_id=7)

    with engine.begin() as connection:
        with pytest.raises(ValueError, match='Invalid private'):
            publications.promote(connection, CURRENT, source_id=7, run_id=8)

    engine = create_engine('sqlite+pysqlite:///:memory:')
    with engine.begin() as connection:
        publications.pointers.create(connection)
        next(iter(publications.pointers.indexes)).drop(connection)
        with pytest.raises(raw.Unavailable, match='STORAGE_INCOMPATIBLE'):
            publications.preflight(connection)
